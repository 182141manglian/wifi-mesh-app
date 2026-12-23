package com.localmesh.comm;

import android.content.Context;
import android.net.ConnectivityManager;
import android.net.LinkAddress;
import android.net.LinkProperties;
import android.net.Network;
import android.net.NetworkCapabilities;
import android.net.RouteInfo;
import android.net.wifi.WifiManager;
import android.os.Build;
import android.os.Handler;
import android.os.Looper;
import android.speech.tts.TextToSpeech;
import android.util.Log;

import com.getcapacitor.JSArray;
import com.getcapacitor.JSObject;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.CapacitorPlugin;

import org.json.JSONObject;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.ConnectException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.InterfaceAddress;
import java.net.NetworkInterface;
import java.net.NoRouteToHostException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

@CapacitorPlugin(name = "LocalMesh")
public class LocalMeshPlugin extends Plugin {
    private static final String TAG = "LocalMeshPlugin";
    private static final int UDP_PORT = 45454;
    private static final int TCP_PORT = 45455;

    private static final int SCAN_CONNECT_TIMEOUT_MS = 450;
    private static final int SCAN_SO_TIMEOUT_MS = 1800;
    private static final int MANUAL_CONNECT_TIMEOUT_MS = 2500;
    private static final int MANUAL_SO_TIMEOUT_MS = 3500;
    private static final int SEND_CONNECT_TIMEOUT_MS = 3500;
    private static final int SEND_SO_TIMEOUT_MS = 10000;
    private static final int MAX_LINE_CHARS = 20 * 1024 * 1024;

    private static final long NET_CACHE_TTL_MS = 2500L;
    private static final long UDP_REPLY_COOLDOWN_MS = 6000L;
    private static final long PEER_EMIT_THROTTLE_MS = 10000L;

    private volatile String myDeviceId = "android-" + System.currentTimeMillis();
    private volatile String myName = "Android";
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean scanning = new AtomicBoolean(false);

    private volatile DatagramSocket udpSocket;
    private volatile ServerSocket tcpServer;
    private volatile Thread udpThread;
    private volatile Thread tcpThread;
    private WifiManager.MulticastLock multicastLock;
    private WifiManager.WifiLock wifiLock;

    // Separate bounded pools so discovery/scans can never starve sendPacket or manual connect
    private final ExecutorService controlExecutor = Executors.newFixedThreadPool(8);
    private final ExecutorService discoveryExecutor = Executors.newFixedThreadPool(4);
    private final ExecutorService clientExecutor = Executors.newFixedThreadPool(16);
    private final ExecutorService scanExecutor = Executors.newFixedThreadPool(24);

    // Throttling maps to stop UDP ping-pong storms and WebView IPC spam
    private final Map<String, Long> lastUdpReplyMs = new ConcurrentHashMap<>();
    private final Map<String, String> lastPeerSignature = new ConcurrentHashMap<>();
    private final Map<String, Long> lastPeerEmitMs = new ConcurrentHashMap<>();

    private volatile NetSnapshot cachedNet = null;
    private volatile long cachedNetAtMs = 0L;

    // Offline Text-to-Speech
    private TextToSpeech tts;
    private volatile boolean ttsReady = false;
    private final Queue<String> pendingSpeech = new ConcurrentLinkedQueue<>();
    private final Handler mainHandler = new Handler(Looper.getMainLooper());

    private static final class SubnetInfo {
        final String ip;
        final int prefixLength;

        SubnetInfo(String ip, int prefixLength) {
            this.ip = ip;
            this.prefixLength = prefixLength;
        }
    }

    private static final class NetSnapshot {
        final List<String> allIps;
        final List<String> wifiIps;
        final List<String> hotspotIps;
        final List<SubnetInfo> subnets;
        final Set<String> broadcasts;
        final String gateway;
        final boolean hasWifiNetwork;

        NetSnapshot(List<String> allIps,
                    List<String> wifiIps,
                    List<String> hotspotIps,
                    List<SubnetInfo> subnets,
                    Set<String> broadcasts,
                    String gateway,
                    boolean hasWifiNetwork) {
            this.allIps = allIps;
            this.wifiIps = wifiIps;
            this.hotspotIps = hotspotIps;
            this.subnets = subnets;
            this.broadcasts = broadcasts;
            this.gateway = gateway;
            this.hasWifiNetwork = hasWifiNetwork;
        }

        String primaryIp() {
            return allIps.isEmpty() ? "0.0.0.0" : allIps.get(0);
        }
    }

    @Override
    public void load() {
        super.load();
        initTts();
    }

    private void initTts() {
        mainHandler.post(() -> {
            if (tts != null) return;
            try {
                Context ctx = getContext().getApplicationContext();
                tts = new TextToSpeech(ctx, status -> {
                    if (status == TextToSpeech.SUCCESS && tts != null) {
                        int res = tts.setLanguage(Locale.forLanguageTag("en-IN"));
                        if (res == TextToSpeech.LANG_MISSING_DATA || res == TextToSpeech.LANG_NOT_SUPPORTED) {
                            res = tts.setLanguage(Locale.ENGLISH);
                        }
                        if (res == TextToSpeech.LANG_MISSING_DATA || res == TextToSpeech.LANG_NOT_SUPPORTED) {
                            tts.setLanguage(Locale.getDefault());
                        }
                        tts.setSpeechRate(0.95f);
                        ttsReady = true;
                        flushPendingSpeech();
                    } else {
                        Log.w(TAG, "TTS init failed: status=" + status);
                        ttsReady = false;
                        tts = null;
                    }
                });
            } catch (Exception e) {
                Log.w(TAG, "TTS error: " + e.getMessage());
                ttsReady = false;
                tts = null;
            }
        });
    }

    private void flushPendingSpeech() {
        if (tts == null || !ttsReady) return;
        String queued;
        while ((queued = pendingSpeech.poll()) != null) {
            try {
                tts.speak(queued, TextToSpeech.QUEUE_ADD, null, "wm_" + System.nanoTime());
            } catch (Exception ignored) {}
        }
    }

    // ==================== CAPACITOR METHODS ====================

    @PluginMethod
    public void startService(PluginCall call) {
        String id = call.getString("deviceId");
        String name = call.getString("name");
        if (id != null && !id.trim().isEmpty()) myDeviceId = id.trim();
        if (name != null && !name.trim().isEmpty()) myName = name.trim();

        running.set(true);
        acquireLocks();
        ensureServersRunning();

        NetSnapshot snap = getNetSnapshot(true);
        discoveryExecutor.execute(() -> {
            broadcastPresence();
            runSubnetTcpScan();
        });

        JSObject ret = new JSObject();
        ret.put("ip", snap.primaryIp());
        call.resolve(ret);
    }

    @PluginMethod
    public void updateName(PluginCall call) {
        String name = call.getString("name");
        if (name != null && !name.trim().isEmpty()) {
            myName = name.trim();
        }
        discoveryExecutor.execute(this::broadcastPresence);
        JSObject ret = new JSObject();
        ret.put("ok", true);
        call.resolve(ret);
    }

    @PluginMethod
    public void scanPeers(PluginCall call) {
        running.set(true);
        acquireLocks();
        ensureServersRunning();

        NetSnapshot snap = getNetSnapshot(true);
        discoveryExecutor.execute(() -> {
            broadcastPresence();
            runSubnetTcpScan();
        });

        JSObject ret = new JSObject();
        ret.put("ip", snap.primaryIp());
        call.resolve(ret);
    }

    @PluginMethod
    public void connectManualIp(PluginCall call) {
        String targetIp = cleanIp(call.getString("ip", ""));
        if (!isValidIpv4(targetIp)) {
            call.reject("Invalid IP address: " + targetIp);
            return;
        }
        NetSnapshot snap = getNetSnapshot(true);
        if (isMyOwnIp(targetIp, snap)) {
            call.reject("Same device IP (" + targetIp + ")");
            return;
        }
        running.set(true);
        acquireLocks();
        ensureServersRunning();

        controlExecutor.execute(() -> {
            try {
                probeIp(targetIp, MANUAL_CONNECT_TIMEOUT_MS, MANUAL_SO_TIMEOUT_MS, true);
                JSObject ret = new JSObject();
                ret.put("ok", true);
                ret.put("ip", targetIp);
                call.resolve(ret);
            } catch (Exception e) {
                call.reject(formatSocketError(e, targetIp));
            }
        });
    }

    @PluginMethod
    public void sendPacket(PluginCall call) {
        String targetIp = cleanIp(call.getString("ip", ""));
        String payload = call.getString("payload", "");
        if (!isValidIpv4(targetIp)) {
            call.reject("Invalid target IP: " + targetIp);
            return;
        }
        if (payload == null || payload.isEmpty()) {
            call.reject("Empty payload");
            return;
        }

        final String cleanPayload = payload.replace("\r", "").replace("\n", "");
        controlExecutor.execute(() -> {
            Socket socket = null;
            try {
                socket = createLocalSocket(targetIp, SEND_CONNECT_TIMEOUT_MS, SEND_SO_TIMEOUT_MS, true);
                BufferedWriter writer = new BufferedWriter(
                        new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
                writer.write(cleanPayload);
                writer.write('\n');
                writer.flush();

                JSObject ret = new JSObject();
                ret.put("ok", true);
                call.resolve(ret);
            } catch (Exception e) {
                call.reject(formatSocketError(e, targetIp));
            } finally {
                closeQuietly(socket);
            }
        });
    }

    @PluginMethod
    public void speak(PluginCall call) {
        String text = call.getString("text", "");
        boolean flush = Boolean.TRUE.equals(call.getBoolean("flush", false));
        if (text == null || text.trim().isEmpty()) {
            JSObject ret = new JSObject();
            ret.put("ok", true);
            call.resolve(ret);
            return;
        }

        final String cleanText = text.trim();
        mainHandler.post(() -> {
            if (tts == null) initTts();
            if (tts != null && ttsReady) {
                try {
                    int mode = flush ? TextToSpeech.QUEUE_FLUSH : TextToSpeech.QUEUE_ADD;
                    tts.speak(cleanText, mode, null, "wm_" + System.nanoTime());
                } catch (Exception ignored) {}
            } else {
                if (pendingSpeech.size() < 12) pendingSpeech.offer(cleanText);
            }
        });

        JSObject ret = new JSObject();
        ret.put("ok", true);
        call.resolve(ret);
    }

    @PluginMethod
    public void getDiagnostics(PluginCall call) {
        NetSnapshot snap = getNetSnapshot(true);
        JSObject ret = new JSObject();
        ret.put("sdkInt", Build.VERSION.SDK_INT);
        ret.put("primaryIp", snap.primaryIp());
        ret.put("allIps", toJsArray(snap.allIps));
        ret.put("wifiIps", toJsArray(snap.wifiIps));
        ret.put("hotspotIps", toJsArray(snap.hotspotIps));
        ret.put("broadcasts", toJsArray(new ArrayList<>(snap.broadcasts)));
        ret.put("gateway", snap.gateway == null ? "" : snap.gateway);
        ret.put("hasWifiNetwork", snap.hasWifiNetwork);
        ret.put("udpListening", udpSocket != null && !udpSocket.isClosed());
        ret.put("tcpListening", tcpServer != null && !tcpServer.isClosed());
        ret.put("scanning", scanning.get());
        ret.put("multicastLockHeld", multicastLock != null && multicastLock.isHeld());
        ret.put("wifiLockHeld", wifiLock != null && wifiLock.isHeld());
        ret.put("ttsReady", ttsReady);
        call.resolve(ret);
    }

    private JSArray toJsArray(List<String> list) {
        JSArray arr = new JSArray();
        for (String item : list) arr.put(item);
        return arr;
    }

    // ==================== LOCKS & SERVERS ====================

    private void acquireLocks() {
        try {
            WifiManager wm = (WifiManager) getContext().getApplicationContext()
                    .getSystemService(Context.WIFI_SERVICE);
            if (wm == null) return;

            if (multicastLock == null) {
                multicastLock = wm.createMulticastLock("LocalMeshMulticast");
                multicastLock.setReferenceCounted(false);
            }
            if (!multicastLock.isHeld()) {
                multicastLock.acquire();
            }

            if (wifiLock == null) {
                int mode = Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q
                        ? WifiManager.WIFI_MODE_FULL_LOW_LATENCY
                        : WifiManager.WIFI_MODE_FULL_HIGH_PERF;
                wifiLock = wm.createWifiLock(mode, "LocalMeshWifiLock");
                wifiLock.setReferenceCounted(false);
            }
            if (!wifiLock.isHeld()) {
                wifiLock.acquire();
            }
        } catch (Exception e) {
            Log.w(TAG, "Lock error: " + e.getMessage());
        }
    }

    private void releaseLocks() {
        try {
            if (multicastLock != null && multicastLock.isHeld()) multicastLock.release();
        } catch (Exception ignored) {}
        try {
            if (wifiLock != null && wifiLock.isHeld()) wifiLock.release();
        } catch (Exception ignored) {}
    }

    private synchronized void ensureServersRunning() {
        if (!running.get()) return;
        if (udpSocket == null || udpSocket.isClosed()) {
            startUdpListener();
        }
        if (tcpServer == null || tcpServer.isClosed()) {
            startTcpServer();
        }
    }

    // ==================== UDP DISCOVERY (45454) — NO PING-PONG LOOP ====================

    private void startUdpListener() {
        Thread t = new Thread(() -> {
            DatagramSocket sock = null;
            try {
                sock = new DatagramSocket(null);
                sock.setReuseAddress(true);
                sock.setBroadcast(true);
                sock.bind(new InetSocketAddress("0.0.0.0", UDP_PORT));
                udpSocket = sock;

                byte[] buf = new byte[4096];
                while (running.get() && !sock.isClosed()) {
                    DatagramPacket packet = new DatagramPacket(buf, buf.length);
                    sock.receive(packet);

                    String senderIp = cleanIp(packet.getAddress().getHostAddress());
                    NetSnapshot snap = getNetSnapshot(false);
                    if (!isValidIpv4(senderIp) || isMyOwnIp(senderIp, snap)) continue;

                    String msg = new String(packet.getData(), packet.getOffset(), packet.getLength(), StandardCharsets.UTF_8).trim();
                    if (msg.isEmpty()) continue;

                    try {
                        JSONObject json = new JSONObject(msg);
                        String peerId = json.optString("deviceId", "");
                        if (peerId.isEmpty() || peerId.equals(myDeviceId)) continue;
                        String peerName = json.optString("name", senderIp);
                        boolean incomingIsReply = json.optBoolean("isReply", false);

                        maybeEmitPeerFound(peerId, peerName, senderIp);

                        if (!incomingIsReply) {
                            long now = System.currentTimeMillis();
                            Long lastReply = lastUdpReplyMs.get(senderIp);
                            if (lastReply == null || (now - lastReply) >= UDP_REPLY_COOLDOWN_MS) {
                                if (lastUdpReplyMs.size() > 128) lastUdpReplyMs.clear();
                                lastUdpReplyMs.put(senderIp, now);
                                sendUdpHelloTo(senderIp, true);
                            }
                        }
                    } catch (Exception ignored) {}
                }
            } catch (Exception e) {
                if (running.get()) Log.w(TAG, "UDP listener stopped: " + e.getMessage());
            } finally {
                closeQuietly(sock);
                if (udpSocket == sock) udpSocket = null;
            }
        }, "LocalMesh-UDP");
        udpThread = t;
        t.setDaemon(true);
        t.start();
    }

    private void sendUdpHelloTo(String targetIp, boolean isReply) {
        if (!isValidIpv4(targetIp)) return;
        discoveryExecutor.execute(() -> {
            byte[] data = buildHelloJson(isReply).getBytes(StandardCharsets.UTF_8);
            DatagramSocket s = null;
            try {
                s = new DatagramSocket();
                s.setBroadcast(true);
                Network wifiNet = findMatchingWifiNetwork(targetIp);
                if (wifiNet != null) {
                    try { wifiNet.bindSocket(s); } catch (Exception ignored) {}
                }
                s.send(new DatagramPacket(data, data.length, InetAddress.getByName(targetIp), UDP_PORT));
            } catch (Exception ignored) {
            } finally {
                closeQuietly(s);
            }
        });
    }

    private void broadcastPresence() {
        NetSnapshot snap = getNetSnapshot(true);
        byte[] data = buildHelloJson(false).getBytes(StandardCharsets.UTF_8);
        Set<String> targets = new LinkedHashSet<>(snap.broadcasts);
        if (snap.gateway != null && isValidIpv4(snap.gateway) && !isMyOwnIp(snap.gateway, snap)) {
            targets.add(snap.gateway);
        }

        sendUdpBatch(data, targets, null);

        Network wifiNet = getActiveWifiNetwork();
        if (wifiNet != null) {
            sendUdpBatch(data, targets, wifiNet);
        }
    }

    private void sendUdpBatch(byte[] data, Set<String> targets, Network bindNetwork) {
        DatagramSocket sock = null;
        try {
            sock = new DatagramSocket();
            sock.setBroadcast(true);
            if (bindNetwork != null) {
                try { bindNetwork.bindSocket(sock); } catch (Exception ignored) {}
            }
            for (String target : targets) {
                if (!isValidIpv4(target)) continue;
                try {
                    sock.send(new DatagramPacket(data, data.length, InetAddress.getByName(target), UDP_PORT));
                } catch (Exception ignored) {}
            }
        } catch (Exception ignored) {
        } finally {
            closeQuietly(sock);
        }
    }

    // ==================== TCP SERVER (45455) ====================

    private void startTcpServer() {
        Thread t = new Thread(() -> {
            ServerSocket srv = null;
            try {
                srv = new ServerSocket();
                srv.setReuseAddress(true);
                srv.bind(new InetSocketAddress("0.0.0.0", TCP_PORT));
                tcpServer = srv;

                while (running.get() && !srv.isClosed()) {
                    Socket client = srv.accept();
                    clientExecutor.execute(() -> handleTcpClient(client));
                }
            } catch (Exception e) {
                if (running.get()) Log.w(TAG, "TCP server stopped: " + e.getMessage());
            } finally {
                closeQuietly(srv);
                if (tcpServer == srv) tcpServer = null;
            }
        }, "LocalMesh-TCP");
        tcpThread = t;
        t.setDaemon(true);
        t.start();
    }

    private void handleTcpClient(Socket socket) {
        try {
            socket.setTcpNoDelay(true);
            socket.setSoTimeout(15000);
            String senderIp = cleanIp(socket.getInetAddress() != null ? socket.getInetAddress().getHostAddress() : "");
            BufferedReader reader = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8), 65536);
            BufferedWriter writer = new BufferedWriter(
                    new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));

            String line;
            while ((line = reader.readLine()) != null) {
                if (line.length() > MAX_LINE_CHARS) {
                    Log.w(TAG, "Dropped oversized packet from " + senderIp);
                    break;
                }
                String trimmed = line.trim();
                if (trimmed.isEmpty()) continue;

                boolean isHello = false;
                if (trimmed.contains("__meshHello")) {
                    try {
                        JSONObject obj = new JSONObject(trimmed);
                        if (obj.optBoolean("__meshHello", false)) {
                            isHello = true;
                            String peerId = obj.optString("deviceId", "");
                            String peerName = obj.optString("name", senderIp);
                            maybeEmitPeerFound(peerId, peerName, senderIp);
                            writer.write(buildHelloJson(true));
                            writer.write('\n');
                            writer.flush();
                        }
                    } catch (Exception ignored) {}
                }

                if (!isHello) {
                    emitPacketReceived(senderIp, trimmed);
                }
            }
        } catch (Exception ignored) {
        } finally {
            closeQuietly(socket);
        }
    }

    // ==================== TCP PROBE & SMART SUBNET SCAN ====================

    private void probeIp(String targetIp, int connectTimeoutMs, int soTimeoutMs, boolean tryActiveWifiFallback) throws Exception {
        if (!isValidIpv4(targetIp)) throw new Exception("Invalid IP address");
        NetSnapshot snap = getNetSnapshot(false);
        if (isMyOwnIp(targetIp, snap)) throw new Exception("Same device IP");

        Socket socket = null;
        try {
            socket = createLocalSocket(targetIp, connectTimeoutMs, soTimeoutMs, tryActiveWifiFallback);

            BufferedWriter writer = new BufferedWriter(
                    new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
            writer.write(buildHelloJson(false));
            writer.write('\n');
            writer.flush();

            BufferedReader reader = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            String reply = reader.readLine();
            if (reply == null || reply.trim().isEmpty()) {
                throw new Exception("No reply from " + targetIp);
            }

            JSONObject obj = new JSONObject(reply.trim());
            if (!obj.optBoolean("__meshHello", false)) {
                throw new Exception("Invalid reply from " + targetIp);
            }
            String peerId = obj.optString("deviceId", "");
            if (peerId.isEmpty()) throw new Exception("Missing deviceId");
            if (peerId.equals(myDeviceId)) throw new Exception("Same deviceId");

            String peerName = obj.optString("name", targetIp);
            maybeEmitPeerFound(peerId, peerName, targetIp);
        } finally {
            closeQuietly(socket);
        }
    }

    private void runSubnetTcpScan() {
        if (!scanning.compareAndSet(false, true)) return;
        try {
            NetSnapshot snap = getNetSnapshot(true);
            if (snap.allIps.isEmpty()) return;

            if (snap.gateway != null && isValidIpv4(snap.gateway) && !isMyOwnIp(snap.gateway, snap)) {
                try { probeIp(snap.gateway, SCAN_CONNECT_TIMEOUT_MS, SCAN_SO_TIMEOUT_MS, false); } catch (Exception ignored) {}
            }

            Set<String> candidates = new LinkedHashSet<>();
            for (SubnetInfo sub : snap.subnets) {
                if (!isPrivateIp(sub.ip)) continue;
                int clamped = Math.max(24, Math.min(30, sub.prefixLength > 0 ? sub.prefixLength : 24));
                long addr = ipv4ToLong(sub.ip);
                if (addr < 0) continue;
                long mask = (0xFFFFFFFFL << (32 - clamped)) & 0xFFFFFFFFL;
                long network = addr & mask;
                long broadcast = network | (~mask & 0xFFFFFFFFL);
                for (long cur = network + 1; cur < broadcast; cur++) {
                    if (cur == addr) continue;
                    String cand = longToIpv4(cur);
                    if (!isMyOwnIp(cand, snap)) candidates.add(cand);
                }
            }

            List<Future<?>> futures = new ArrayList<>();
            for (final String candidate : candidates) {
                if (!running.get()) break;
                futures.add(scanExecutor.submit(() -> {
                    try {
                        probeIp(candidate, SCAN_CONNECT_TIMEOUT_MS, SCAN_SO_TIMEOUT_MS, false);
                    } catch (Exception ignored) {}
                }));
            }
            for (Future<?> f : futures) {
                try { f.get(); } catch (Exception ignored) {}
            }
        } finally {
            scanning.set(false);
        }
    }

    // ==================== SOCKET CREATION & NETWORK SNAPSHOT ====================

    private Socket createLocalSocket(String targetIp, int connectTimeoutMs, int soTimeoutMs, boolean tryActiveWifiFallback) throws Exception {
        Exception lastErr = null;
        Network matchingWifi = findMatchingWifiNetwork(targetIp);

        if (matchingWifi != null) {
            Socket s = null;
            try {
                s = matchingWifi.getSocketFactory().createSocket();
                s.setTcpNoDelay(true);
                s.setSoTimeout(soTimeoutMs);
                s.connect(new InetSocketAddress(targetIp, TCP_PORT), connectTimeoutMs);
                return s;
            } catch (Exception e) {
                closeQuietly(s);
                lastErr = e;
            }
        }

        Socket unbound = null;
        try {
            unbound = new Socket();
            unbound.setTcpNoDelay(true);
            unbound.setSoTimeout(soTimeoutMs);
            unbound.connect(new InetSocketAddress(targetIp, TCP_PORT), connectTimeoutMs);
            return unbound;
        } catch (Exception e) {
            closeQuietly(unbound);
            lastErr = e;
        }

        if (tryActiveWifiFallback && matchingWifi == null && isPrivateIp(targetIp)) {
            Network activeWifi = getActiveWifiNetwork();
            if (activeWifi != null) {
                Socket s = null;
                try {
                    s = activeWifi.getSocketFactory().createSocket();
                    s.setTcpNoDelay(true);
                    s.setSoTimeout(soTimeoutMs);
                    s.connect(new InetSocketAddress(targetIp, TCP_PORT), connectTimeoutMs);
                    return s;
                } catch (Exception e) {
                    closeQuietly(s);
                    lastErr = e;
                }
            }
        }

        throw lastErr != null ? lastErr : new Exception("Connect failed");
    }

    private Network getActiveWifiNetwork() {
        try {
            ConnectivityManager cm = (ConnectivityManager) getContext().getApplicationContext()
                    .getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm == null) return null;
            for (Network net : cm.getAllNetworks()) {
                NetworkCapabilities caps = cm.getNetworkCapabilities(net);
                if (caps != null
                        && caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)
                        && caps.hasCapability(NetworkCapabilities.NET_CAPABILITY_NOT_VPN)) {
                    return net;
                }
            }
        } catch (Exception ignored) {}
        return null;
    }

    private Network findMatchingWifiNetwork(String targetIp) {
        try {
            ConnectivityManager cm = (ConnectivityManager) getContext().getApplicationContext()
                    .getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm == null) return null;
            for (Network net : cm.getAllNetworks()) {
                NetworkCapabilities caps = cm.getNetworkCapabilities(net);
                if (caps == null
                        || !caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)
                        || !caps.hasCapability(NetworkCapabilities.NET_CAPABILITY_NOT_VPN)) {
                    continue;
                }
                LinkProperties lp = cm.getLinkProperties(net);
                if (lp == null) continue;
                for (LinkAddress la : lp.getLinkAddresses()) {
                    if (la.getAddress() instanceof Inet4Address) {
                        String netIp = cleanIp(la.getAddress().getHostAddress());
                        if (sameSubnet(netIp, targetIp, la.getPrefixLength())) {
                            return net;
                        }
                    }
                }
            }
        } catch (Exception ignored) {}
        return null;
    }

    private NetSnapshot getNetSnapshot(boolean forceRefresh) {
        long now = System.currentTimeMillis();
        NetSnapshot cur = cachedNet;
        if (!forceRefresh && cur != null && (now - cachedNetAtMs) < NET_CACHE_TTL_MS) {
            return cur;
        }

        Set<String> hotspotSet = new LinkedHashSet<>();
        Set<String> wifiSet = new LinkedHashSet<>();
        Set<String> otherPrivateSet = new LinkedHashSet<>();
        List<SubnetInfo> subnets = new ArrayList<>();
        Set<String> broadcasts = new LinkedHashSet<>();
        broadcasts.add("255.255.255.255");

        String gateway = null;
        boolean hasWifiNet = false;

        try {
            ConnectivityManager cm = (ConnectivityManager) getContext().getApplicationContext()
                    .getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm != null) {
                for (Network net : cm.getAllNetworks()) {
                    NetworkCapabilities caps = cm.getNetworkCapabilities(net);
                    if (caps == null
                            || !caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)
                            || !caps.hasCapability(NetworkCapabilities.NET_CAPABILITY_NOT_VPN)) {
                        continue;
                    }
                    hasWifiNet = true;
                    LinkProperties lp = cm.getLinkProperties(net);
                    if (lp == null) continue;
                    for (LinkAddress la : lp.getLinkAddresses()) {
                        if (la.getAddress() instanceof Inet4Address) {
                            String ip = cleanIp(la.getAddress().getHostAddress());
                            if (isValidIpv4(ip) && !ip.startsWith("169.254.")) {
                                wifiSet.add(ip);
                                int pfx = la.getPrefixLength();
                                subnets.add(new SubnetInfo(ip, pfx));
                                addSubnetBroadcasts(ip, pfx, broadcasts);
                            }
                        }
                    }
                    for (RouteInfo route : lp.getRoutes()) {
                        if (route.isDefaultRoute() && route.getGateway() instanceof Inet4Address) {
                            String gw = cleanIp(route.getGateway().getHostAddress());
                            if (isValidIpv4(gw)) {
                                gateway = gw;
                                break;
                            }
                        }
                    }
                }
            }
        } catch (Exception ignored) {}

        try {
            Enumeration<NetworkInterface> ifaces = NetworkInterface.getNetworkInterfaces();
            while (ifaces != null && ifaces.hasMoreElements()) {
                NetworkInterface ni = ifaces.nextElement();
                if (ni == null || !ni.isUp() || ni.isLoopback()) continue;
                String name = ni.getName() == null ? "" : ni.getName().toLowerCase(Locale.ROOT);
                if (isExcludedInterface(name)) continue;

                boolean isHotspot = name.startsWith("ap") || name.contains("swlan")
                        || name.contains("softap") || name.contains("tether")
                        || name.equals("wlan1") || name.equals("wlan2");
                boolean isWifi = name.contains("wlan") || name.contains("wifi");

                for (InterfaceAddress ia : ni.getInterfaceAddresses()) {
                    if (!(ia.getAddress() instanceof Inet4Address)) continue;
                    String ip = cleanIp(ia.getAddress().getHostAddress());
                    if (!isValidIpv4(ip) || ip.startsWith("169.254.")) continue;

                    int pfx = ia.getNetworkPrefixLength();
                    if (isHotspot && isPrivateIp(ip)) {
                        hotspotSet.add(ip);
                        subnets.add(new SubnetInfo(ip, pfx));
                    } else if (isWifi && isPrivateIp(ip)) {
                        wifiSet.add(ip);
                        subnets.add(new SubnetInfo(ip, pfx));
                    } else if (isPrivateIp(ip)) {
                        otherPrivateSet.add(ip);
                        subnets.add(new SubnetInfo(ip, pfx));
                    } else {
                        continue;
                    }

                    InetAddress b = ia.getBroadcast();
                    if (b instanceof Inet4Address) {
                        String bIp = cleanIp(b.getHostAddress());
                        if (isValidIpv4(bIp)) broadcasts.add(bIp);
                    }
                    addSubnetBroadcasts(ip, pfx, broadcasts);
                }
            }
        } catch (Exception ignored) {}

        Set<String> ordered = new LinkedHashSet<>();
        ordered.addAll(hotspotSet);
        ordered.addAll(wifiSet);
        ordered.addAll(otherPrivateSet);

        NetSnapshot snap = new NetSnapshot(
                Collections.unmodifiableList(new ArrayList<>(ordered)),
                Collections.unmodifiableList(new ArrayList<>(wifiSet)),
                Collections.unmodifiableList(new ArrayList<>(hotspotSet)),
                Collections.unmodifiableList(subnets),
                Collections.unmodifiableSet(broadcasts),
                gateway,
                hasWifiNet
        );
        cachedNet = snap;
        cachedNetAtMs = now;
        return snap;
    }

    private void addSubnetBroadcasts(String ip, int prefixLen, Set<String> out) {
        int clamped = Math.max(16, Math.min(30, prefixLen > 0 ? prefixLen : 24));
        long addr = ipv4ToLong(ip);
        if (addr >= 0) {
            long mask = (0xFFFFFFFFL << (32 - clamped)) & 0xFFFFFFFFL;
            long bcast = (addr & mask) | (~mask & 0xFFFFFFFFL);
            out.add(longToIpv4(bcast));
        }
        int dot = ip.lastIndexOf('.');
        if (dot > 0) out.add(ip.substring(0, dot + 1) + "255");
    }

    private boolean isExcludedInterface(String name) {
        return name.startsWith("lo")
                || name.contains("dummy")
                || name.contains("rmnet")
                || name.contains("ccmni")
                || name.contains("pdp")
                || name.contains("wwan")
                || name.contains("clat")
                || name.contains("epdg")
                || name.contains("iwlan")
                || name.contains("ims")
                || name.contains("seth")
                || name.contains("lte")
                || name.contains("nr")
                || name.startsWith("tun")
                || name.startsWith("tap")
                || name.startsWith("ppp")
                || name.startsWith("p2p")
                || name.contains("ipsec")
                || name.contains("ip6tnl")
                || name.contains("sit")
                || name.contains("veth")
                || name.contains("docker")
                || name.contains("bt-pan")
                || name.contains("ncm")
                || name.contains("rndis")
                || name.contains("usb");
    }

    private boolean isMyOwnIp(String ip, NetSnapshot snap) {
        String c = cleanIp(ip);
        return "127.0.0.1".equals(c) || snap.allIps.contains(c);
    }

    private boolean isPrivateIp(String ip) {
        if (ip.startsWith("192.168.") || ip.startsWith("10.")) return true;
        String[] p = ip.split("\\.");
        if (p.length != 4) return false;
        try {
            int first = Integer.parseInt(p[0]);
            int second = Integer.parseInt(p[1]);
            return first == 172 && second >= 16 && second <= 31;
        } catch (Exception e) {
            return false;
        }
    }

    private String cleanIp(String raw) {
        if (raw == null) return "";
        String s = raw.trim();
        if (s.startsWith("/")) s = s.substring(1);
        if (s.startsWith("::ffff:")) s = s.substring(7);
        int pct = s.indexOf('%');
        if (pct > 0) s = s.substring(0, pct);
        return s;
    }

    private boolean isValidIpv4(String ip) {
        if (ip == null || ip.isEmpty() || "0.0.0.0".equals(ip)) return false;
        String[] p = ip.split("\\.");
        if (p.length != 4) return false;
        try {
            for (String o : p) {
                if (o.isEmpty() || o.length() > 3) return false;
                int v = Integer.parseInt(o);
                if (v < 0 || v > 255) return false;
            }
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private long ipv4ToLong(String ip) {
        if (!isValidIpv4(ip)) return -1;
        String[] p = ip.split("\\.");
        return (Long.parseLong(p[0]) << 24)
                | (Long.parseLong(p[1]) << 16)
                | (Long.parseLong(p[2]) << 8)
                | Long.parseLong(p[3]);
    }

    private String longToIpv4(long val) {
        return ((val >> 24) & 0xFF) + "."
                + ((val >> 16) & 0xFF) + "."
                + ((val >> 8) & 0xFF) + "."
                + (val & 0xFF);
    }

    private boolean sameSubnet(String ipA, String ipB, int prefixLen) {
        long a = ipv4ToLong(ipA);
        long b = ipv4ToLong(ipB);
        if (a < 0 || b < 0 || prefixLen < 0 || prefixLen > 32) return false;
        long mask = prefixLen == 0 ? 0L : (0xFFFFFFFFL << (32 - prefixLen)) & 0xFFFFFFFFL;
        return (a & mask) == (b & mask);
    }

    private String buildHelloJson(boolean isReply) {
        try {
            JSONObject obj = new JSONObject();
            obj.put("__meshHello", true);
            obj.put("isReply", isReply);
            obj.put("deviceId", myDeviceId);
            obj.put("name", myName);
            obj.put("ip", getNetSnapshot(false).primaryIp());
            return obj.toString();
        } catch (Exception e) {
            return "{\"__meshHello\":true,\"isReply\":" + isReply + ",\"deviceId\":\"" + myDeviceId + "\",\"name\":\"Android\"}";
        }
    }

    private void maybeEmitPeerFound(String deviceId, String name, String ip) {
        if (deviceId == null || deviceId.isEmpty() || deviceId.equals(myDeviceId)) return;
        NetSnapshot snap = getNetSnapshot(false);
        if (!isValidIpv4(ip) || isMyOwnIp(ip, snap)) return;

        String safeName = (name == null || name.trim().isEmpty()) ? ip : name.trim();
        String sig = ip + "|" + safeName;
        long now = System.currentTimeMillis();
        String prevSig = lastPeerSignature.get(deviceId);
        Long prevTime = lastPeerEmitMs.get(deviceId);

        if (sig.equals(prevSig) && prevTime != null && (now - prevTime) < PEER_EMIT_THROTTLE_MS) {
            return;
        }
        if (lastPeerSignature.size() > 128) {
            lastPeerSignature.clear();
            lastPeerEmitMs.clear();
        }
        lastPeerSignature.put(deviceId, sig);
        lastPeerEmitMs.put(deviceId, now);

        JSObject obj = new JSObject();
        obj.put("__meshHello", true);
        obj.put("deviceId", deviceId);
        obj.put("name", safeName);
        obj.put("ip", ip);
        notifyListeners("peerFound", obj);
    }

    private void emitPacketReceived(String senderIp, String payload) {
        JSObject obj = new JSObject();
        obj.put("senderIp", senderIp);
        obj.put("payload", payload);
        notifyListeners("packetReceived", obj);
    }

    private String formatSocketError(Exception e, String targetIp) {
        if (e instanceof SocketTimeoutException) {
            return "Timeout (" + targetIp + ") — Check AP Isolation / Wi-Fi / Firewall";
        }
        if (e instanceof ConnectException) {
            return "Refused (" + targetIp + ":" + TCP_PORT + ") — App not open/blocked";
        }
        if (e instanceof NoRouteToHostException) {
            return "No route (" + targetIp + ") — Check same Wi-Fi & Mobile Data OFF";
        }
        String msg = e.getMessage();
        if (msg == null || msg.trim().isEmpty()) return e.getClass().getSimpleName();
        return msg;
    }

    private void closeQuietly(Socket s) {
        if (s != null) {
            try { s.close(); } catch (Exception ignored) {}
        }
    }

    private void closeQuietly(DatagramSocket s) {
        if (s != null) {
            try { s.close(); } catch (Exception ignored) {}
        }
    }

    private void closeQuietly(ServerSocket s) {
        if (s != null) {
            try { s.close(); } catch (Exception ignored) {}
        }
    }

    @Override
    protected void handleOnDestroy() {
        running.set(false);
        closeQuietly(udpSocket);
        closeQuietly(tcpServer);
        if (udpThread != null) udpThread.interrupt();
        if (tcpThread != null) tcpThread.interrupt();
        releaseLocks();

        mainHandler.post(() -> {
            if (tts != null) {
                try {
                    tts.stop();
                    tts.shutdown();
                } catch (Exception ignored) {}
                tts = null;
                ttsReady = false;
            }
        });

        controlExecutor.shutdownNow();
        discoveryExecutor.shutdownNow();
        clientExecutor.shutdownNow();
        scanExecutor.shutdownNow();
        super.handleOnDestroy();
    }
}