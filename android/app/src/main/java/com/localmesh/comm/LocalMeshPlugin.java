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
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.InterfaceAddress;
import java.net.NetworkInterface;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Queue;
import java.util.Set;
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
    private static final int MANUAL_CONNECT_TIMEOUT_MS = 2500;
    private static final int SEND_TIMEOUT_MS = 10000;
    private static final int MAX_LINE_CHARS = 20 * 1024 * 1024; // Supports up to ~8 MB video DataURL

    private volatile String myDeviceId = "android-" + System.currentTimeMillis();
    private volatile String myName = "Android";
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean scanning = new AtomicBoolean(false);

    private DatagramSocket udpSocket;
    private ServerSocket tcpServer;
    private WifiManager.MulticastLock multicastLock;
    private WifiManager.WifiLock wifiLock;

    private final ExecutorService ioExecutor = Executors.newCachedThreadPool();
    private final ExecutorService clientExecutor = Executors.newFixedThreadPool(16);
    private final ExecutorService scanExecutor = Executors.newFixedThreadPool(32);

    // Offline Text-to-Speech
    private TextToSpeech tts;
    private volatile boolean ttsReady = false;
    private final Queue<String> pendingSpeech = new ConcurrentLinkedQueue<>();
    private final Handler mainHandler = new Handler(Looper.getMainLooper());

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
                    }
                });
            } catch (Exception e) {
                Log.w(TAG, "TTS error: " + e.getMessage());
            }
        });
    }

    private void flushPendingSpeech() {
        if (tts == null || !ttsReady) return;
        String queued;
        while ((queued = pendingSpeech.poll()) != null) {
            tts.speak(queued, TextToSpeech.QUEUE_ADD, null, "wm_" + System.nanoTime());
        }
    }

    // ==================== CAPACITOR METHODS ====================

    @PluginMethod
    public void startService(PluginCall call) {
        String id = call.getString("deviceId");
        String name = call.getString("name");
        if (id != null && !id.trim().isEmpty()) myDeviceId = id.trim();
        if (name != null && !name.trim().isEmpty()) myName = name.trim();

        acquireLocks();

        if (running.compareAndSet(false, true)) {
            startUdpListener();
            startTcpServer();
        }

        ioExecutor.execute(() -> {
            broadcastPresence();
            runSubnetTcpScan();
        });

        JSObject ret = new JSObject();
        ret.put("ip", getLocalIpAddress());
        call.resolve(ret);
    }

    @PluginMethod
    public void updateName(PluginCall call) {
        String name = call.getString("name");
        if (name != null && !name.trim().isEmpty()) {
            myName = name.trim();
        }
        ioExecutor.execute(() -> {
            broadcastPresence();
            runSubnetTcpScan();
        });
        JSObject ret = new JSObject();
        ret.put("ok", true);
        call.resolve(ret);
    }

    @PluginMethod
    public void scanPeers(PluginCall call) {
        acquireLocks();
        ioExecutor.execute(() -> {
            broadcastPresence();
            runSubnetTcpScan();
        });
        JSObject ret = new JSObject();
        ret.put("ip", getLocalIpAddress());
        call.resolve(ret);
    }

    @PluginMethod
    public void connectManualIp(PluginCall call) {
        String targetIp = cleanIp(call.getString("ip", ""));
        if (!isValidIpv4(targetIp)) {
            call.reject("Invalid IP address: " + targetIp);
            return;
        }
        if (isMyOwnIp(targetIp)) {
            call.reject("Same device IP (" + targetIp + ")");
            return;
        }

        ioExecutor.execute(() -> {
            try {
                probeIp(targetIp, MANUAL_CONNECT_TIMEOUT_MS);
                JSObject ret = new JSObject();
                ret.put("ok", true);
                ret.put("ip", targetIp);
                call.resolve(ret);
            } catch (Exception e) {
                call.reject(formatSocketError(e));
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
        ioExecutor.execute(() -> {
            Socket socket = null;
            try {
                socket = createConfiguredSocket(targetIp, SEND_TIMEOUT_MS);
                socket.connect(new InetSocketAddress(targetIp, TCP_PORT), SEND_TIMEOUT_MS);

                BufferedWriter writer = new BufferedWriter(
                        new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
                writer.write(cleanPayload);
                writer.write('\n');
                writer.flush();

                JSObject ret = new JSObject();
                ret.put("ok", true);
                call.resolve(ret);
            } catch (Exception e) {
                call.reject(formatSocketError(e));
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
                int mode = flush ? TextToSpeech.QUEUE_FLUSH : TextToSpeech.QUEUE_ADD;
                tts.speak(cleanText, mode, null, "wm_" + System.nanoTime());
            } else {
                if (pendingSpeech.size() < 12) pendingSpeech.offer(cleanText);
            }
        });

        JSObject ret = new JSObject();
        ret.put("ok", true);
        call.resolve(ret);
    }

    // ==================== LOCKS ====================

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

    // ==================== UDP DISCOVERY (45454) ====================

    private void startUdpListener() {
        ioExecutor.execute(() -> {
            try {
                if (udpSocket != null && !udpSocket.isClosed()) return;
                DatagramSocket sock = new DatagramSocket(null);
                sock.setReuseAddress(true);
                sock.setBroadcast(true);
                sock.bind(new InetSocketAddress(UDP_PORT));
                udpSocket = sock;

                byte[] buf = new byte[4096];
                while (running.get() && !sock.isClosed()) {
                    DatagramPacket packet = new DatagramPacket(buf, buf.length);
                    sock.receive(packet);

                    String senderIp = cleanIp(packet.getAddress().getHostAddress());
                    if (!isValidIpv4(senderIp) || isMyOwnIp(senderIp)) continue;

                    String msg = new String(packet.getData(), packet.getOffset(), packet.getLength(), StandardCharsets.UTF_8).trim();
                    if (msg.isEmpty()) continue;

                    try {
                        JSONObject json = new JSONObject(msg);
                        String peerId = json.optString("deviceId", "");
                        if (peerId.isEmpty() || peerId.equals(myDeviceId)) continue;
                        String peerName = json.optString("name", senderIp);
                        emitPeerFound(peerId, peerName, senderIp);

                        // Reply directly over UDP so discovery works both ways
                        sendUdpHelloTo(senderIp);
                    } catch (Exception ignored) {}
                }
            } catch (Exception e) {
                if (running.get()) Log.w(TAG, "UDP listener stopped: " + e.getMessage());
            }
        });
    }

    private void sendUdpHelloTo(String targetIp) {
        if (!isValidIpv4(targetIp)) return;
        ioExecutor.execute(() -> {
            byte[] data = buildHelloJson().getBytes(StandardCharsets.UTF_8);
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
        byte[] data = buildHelloJson().getBytes(StandardCharsets.UTF_8);
        Set<String> targets = getBroadcastAddresses();

        // 1. Send unbound (covers Hotspot AP host interfaces)
        DatagramSocket unbound = null;
        try {
            unbound = new DatagramSocket();
            unbound.setBroadcast(true);
            for (String target : targets) {
                try {
                    unbound.send(new DatagramPacket(data, data.length, InetAddress.getByName(target), UDP_PORT));
                } catch (Exception ignored) {}
            }
        } catch (Exception ignored) {
        } finally {
            closeQuietly(unbound);
        }

        // 2. Also send explicitly bound to Wi-Fi client Network (offline No-Internet hotspot fix)
        Network wifiNet = getActiveWifiNetwork();
        if (wifiNet != null) {
            DatagramSocket bound = null;
            try {
                bound = new DatagramSocket();
                bound.setBroadcast(true);
                wifiNet.bindSocket(bound);
                for (String target : targets) {
                    try {
                        bound.send(new DatagramPacket(data, data.length, InetAddress.getByName(target), UDP_PORT));
                    } catch (Exception ignored) {}
                }
            } catch (Exception ignored) {
            } finally {
                closeQuietly(bound);
            }
        }
    }

    // ==================== TCP SERVER (45455) ====================

    private void startTcpServer() {
        ioExecutor.execute(() -> {
            try {
                if (tcpServer != null && !tcpServer.isClosed()) return;
                ServerSocket srv = new ServerSocket();
                srv.setReuseAddress(true);
                srv.bind(new InetSocketAddress("0.0.0.0", TCP_PORT));
                tcpServer = srv;

                while (running.get() && !srv.isClosed()) {
                    Socket client = srv.accept();
                    clientExecutor.execute(() -> handleTcpClient(client));
                }
            } catch (Exception e) {
                if (running.get()) Log.w(TAG, "TCP server stopped: " + e.getMessage());
            }
        });
    }

    private void handleTcpClient(Socket socket) {
        try {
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
                try {
                    JSONObject obj = new JSONObject(trimmed);
                    if (obj.optBoolean("__meshHello", false)) {
                        isHello = true;
                        String peerId = obj.optString("deviceId", "");
                        String peerName = obj.optString("name", senderIp);
                        if (!peerId.isEmpty() && !peerId.equals(myDeviceId)) {
                            emitPeerFound(peerId, peerName, senderIp);
                        }
                        writer.write(buildHelloJson());
                        writer.write('\n');
                        writer.flush();
                    }
                } catch (Exception ignored) {}

                if (!isHello) {
                    emitPacketReceived(senderIp, trimmed);
                }
            }
        } catch (Exception ignored) {
        } finally {
            closeQuietly(socket);
        }
    }

    // ==================== TCP PROBE & SUBNET SCAN ====================

    private void probeIp(String targetIp, int timeoutMs) throws Exception {
        if (!isValidIpv4(targetIp)) throw new Exception("Invalid IP address");
        if (isMyOwnIp(targetIp)) throw new Exception("Same device IP");

        Socket socket = null;
        try {
            socket = createConfiguredSocket(targetIp, timeoutMs);
            socket.connect(new InetSocketAddress(targetIp, TCP_PORT), timeoutMs);

            BufferedWriter writer = new BufferedWriter(
                    new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
            writer.write(buildHelloJson());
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
            emitPeerFound(peerId, peerName, targetIp);
        } finally {
            closeQuietly(socket);
        }
    }

    private void runSubnetTcpScan() {
        if (!scanning.compareAndSet(false, true)) return;
        try {
            List<String> myIps = getLocalIps();
            Set<String> prefixes = new LinkedHashSet<>();
            for (String ip : myIps) {
                int dot = ip.lastIndexOf('.');
                if (dot > 0) prefixes.add(ip.substring(0, dot + 1));
            }

            // Probe Wi-Fi default gateway first for faster Laptop/Host discovery
            String gw = getWifiGatewayIpv4();
            if (gw != null && !isMyOwnIp(gw)) {
                try { probeIp(gw, SCAN_CONNECT_TIMEOUT_MS); } catch (Exception ignored) {}
            }

            List<Future<?>> futures = new ArrayList<>();
            for (String prefix : prefixes) {
                for (int i = 1; i <= 254; i++) {
                    final String candidate = prefix + i;
                    if (isMyOwnIp(candidate)) continue;
                    futures.add(scanExecutor.submit(() -> {
                        try {
                            probeIp(candidate, SCAN_CONNECT_TIMEOUT_MS);
                        } catch (Exception ignored) {}
                    }));
                }
            }
            for (Future<?> f : futures) {
                try { f.get(); } catch (Exception ignored) {}
            }
        } finally {
            scanning.set(false);
        }
    }

    // ==================== NETWORK BINDING & IP HELPERS ====================

    private Socket createConfiguredSocket(String targetIp, int soTimeoutMs) throws Exception {
        Socket socket = new Socket();
        socket.setSoTimeout(soTimeoutMs);
        socket.setTcpNoDelay(true);
        Network net = findMatchingWifiNetwork(targetIp);
        if (net != null) {
            try {
                net.bindSocket(socket);
            } catch (Exception e) {
                Log.w(TAG, "bindSocket skipped: " + e.getMessage());
            }
        }
        return socket;
    }

    private Network getActiveWifiNetwork() {
        try {
            ConnectivityManager cm = (ConnectivityManager) getContext().getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm == null) return null;
            for (Network net : cm.getAllNetworks()) {
                NetworkCapabilities caps = cm.getNetworkCapabilities(net);
                if (caps != null && caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)) {
                    return net;
                }
            }
        } catch (Exception ignored) {}
        return null;
    }

    private Network findMatchingWifiNetwork(String targetIp) {
        try {
            ConnectivityManager cm = (ConnectivityManager) getContext().getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm == null) return null;
            long targetLong = ipv4ToLong(targetIp);
            if (targetLong < 0) return null;

            for (Network net : cm.getAllNetworks()) {
                NetworkCapabilities caps = cm.getNetworkCapabilities(net);
                if (caps == null || !caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)) continue;
                LinkProperties lp = cm.getLinkProperties(net);
                if (lp == null) continue;
                for (LinkAddress la : lp.getLinkAddresses()) {
                    if (la.getAddress() instanceof Inet4Address) {
                        String netIp = la.getAddress().getHostAddress();
                        int prefix = la.getPrefixLength();
                        if (sameSubnet(netIp, targetIp, prefix)) {
                            return net;
                        }
                    }
                }
            }
        } catch (Exception ignored) {}
        return null;
    }

    private String getWifiGatewayIpv4() {
        try {
            ConnectivityManager cm = (ConnectivityManager) getContext().getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm == null) return null;
            Network wifi = getActiveWifiNetwork();
            if (wifi == null) return null;
            LinkProperties lp = cm.getLinkProperties(wifi);
            if (lp == null) return null;
            for (RouteInfo route : lp.getRoutes()) {
                if (route.isDefaultRoute() && route.getGateway() instanceof Inet4Address) {
                    String gw = cleanIp(route.getGateway().getHostAddress());
                    if (isValidIpv4(gw) && !gw.equals("0.0.0.0")) return gw;
                }
            }
        } catch (Exception ignored) {}
        return null;
    }

    private List<String> getLocalIps() {
        List<String> hotspotPrivate = new ArrayList<>();
        List<String> wifiPrivate = new ArrayList<>();
        List<String> otherPrivate = new ArrayList<>();
        List<String> fallback = new ArrayList<>();

        try {
            Enumeration<NetworkInterface> ifaces = NetworkInterface.getNetworkInterfaces();
            while (ifaces != null && ifaces.hasMoreElements()) {
                NetworkInterface ni = ifaces.nextElement();
                if (ni == null || !ni.isUp() || ni.isLoopback()) continue;
                String name = ni.getName() == null ? "" : ni.getName().toLowerCase(Locale.ROOT);
                if (isCellularOrVirtual(name)) continue;

                boolean isHotspot = name.startsWith("ap") || name.contains("swlan")
                        || name.contains("softap") || name.contains("rndis") || name.contains("tether")
                        || name.equals("wlan1") || name.equals("wlan2");
                boolean isWifi = name.contains("wlan") || name.contains("wifi");

                Enumeration<InetAddress> addrs = ni.getInetAddresses();
                while (addrs.hasMoreElements()) {
                    InetAddress addr = addrs.nextElement();
                    if (!(addr instanceof Inet4Address) || addr.isLoopbackAddress()) continue;
                    String ip = cleanIp(addr.getHostAddress());
                    if (!isValidIpv4(ip) || ip.startsWith("169.254.")) continue;

                    if (isHotspot && isPrivateIp(ip)) hotspotPrivate.add(ip);
                    else if (isWifi && isPrivateIp(ip)) wifiPrivate.add(ip);
                    else if (isPrivateIp(ip)) otherPrivate.add(ip);
                    else fallback.add(ip);
                }
            }
        } catch (Exception ignored) {}

        Set<String> ordered = new LinkedHashSet<>();
        ordered.addAll(hotspotPrivate);
        ordered.addAll(wifiPrivate);
        ordered.addAll(otherPrivate);
        ordered.addAll(fallback);
        return new ArrayList<>(ordered);
    }

    private String getLocalIpAddress() {
        List<String> ips = getLocalIps();
        return ips.isEmpty() ? "0.0.0.0" : ips.get(0);
    }

    private boolean isMyOwnIp(String ip) {
        return getLocalIps().contains(cleanIp(ip)) || "127.0.0.1".equals(cleanIp(ip));
    }

    private Set<String> getBroadcastAddresses() {
        Set<String> bcasts = new LinkedHashSet<>();
        bcasts.add("255.255.255.255");
        try {
            Enumeration<NetworkInterface> ifaces = NetworkInterface.getNetworkInterfaces();
            while (ifaces != null && ifaces.hasMoreElements()) {
                NetworkInterface ni = ifaces.nextElement();
                if (ni == null || !ni.isUp() || ni.isLoopback()) continue;
                String name = ni.getName() == null ? "" : ni.getName().toLowerCase(Locale.ROOT);
                if (isCellularOrVirtual(name)) continue;

                for (InterfaceAddress ia : ni.getInterfaceAddresses()) {
                    if (!(ia.getAddress() instanceof Inet4Address)) continue;
                    String ip = cleanIp(ia.getAddress().getHostAddress());
                    if (!isValidIpv4(ip) || ip.startsWith("169.254.")) continue;

                    InetAddress b = ia.getBroadcast();
                    if (b instanceof Inet4Address) {
                        String bIp = cleanIp(b.getHostAddress());
                        if (isValidIpv4(bIp)) bcasts.add(bIp);
                    }
                    int dot = ip.lastIndexOf('.');
                    if (dot > 0) bcasts.add(ip.substring(0, dot + 1) + "255");
                }
            }
        } catch (Exception ignored) {}
        return bcasts;
    }

    private boolean isCellularOrVirtual(String name) {
        return name.startsWith("lo")
                || name.contains("dummy")
                || name.contains("rmnet")
                || name.contains("ccmni")
                || name.contains("pdp")
                || name.contains("wwan")
                || name.contains("clat")
                || name.startsWith("tun")
                || name.startsWith("tap")
                || name.startsWith("ppp")
                || name.contains("ipsec")
                || name.contains("ip6tnl")
                || name.contains("sit")
                || name.contains("veth")
                || name.contains("docker")
                || name.contains("bt-pan");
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
        if (ip == null) return false;
        String[] p = ip.split("\\.");
        if (p.length != 4) return false;
        try {
            for (String o : p) {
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

    private boolean sameSubnet(String ipA, String ipB, int prefixLen) {
        long a = ipv4ToLong(ipA);
        long b = ipv4ToLong(ipB);
        if (a < 0 || b < 0 || prefixLen < 0 || prefixLen > 32) return false;
        long mask = prefixLen == 0 ? 0L : (0xFFFFFFFFL << (32 - prefixLen)) & 0xFFFFFFFFL;
        return (a & mask) == (b & mask);
    }

    private String buildHelloJson() {
        try {
            JSONObject obj = new JSONObject();
            obj.put("__meshHello", true);
            obj.put("deviceId", myDeviceId);
            obj.put("name", myName);
            obj.put("ip", getLocalIpAddress());
            return obj.toString();
        } catch (Exception e) {
            return "{\"__meshHello\":true,\"deviceId\":\"" + myDeviceId + "\",\"name\":\"Android\"}";
        }
    }

    private void emitPeerFound(String deviceId, String name, String ip) {
        JSObject obj = new JSObject();
        obj.put("__meshHello", true);
        obj.put("deviceId", deviceId);
        obj.put("name", name);
        obj.put("ip", ip);
        notifyListeners("peerFound", obj);
    }

    private void emitPacketReceived(String senderIp, String payload) {
        JSObject obj = new JSObject();
        obj.put("senderIp", senderIp);
        obj.put("payload", payload);
        notifyListeners("packetReceived", obj);
    }

    private String formatSocketError(Exception e) {
        if (e instanceof SocketTimeoutException) return "Connection timed out";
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

        ioExecutor.shutdownNow();
        clientExecutor.shutdownNow();
        scanExecutor.shutdownNow();
        super.handleOnDestroy();
    }
}