package com.localmesh.comm;

import android.content.Context;
import android.net.wifi.WifiManager;
import com.getcapacitor.JSObject;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.CapacitorPlugin;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.InterfaceAddress;
import java.net.NetworkInterface;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@CapacitorPlugin(name = "LocalMesh")
public class LocalMeshPlugin extends Plugin {
    private static final int UDP_PORT = 45454;
    private static final int TCP_PORT = 45455;

    private volatile boolean isRunning = false;
    private String myDeviceId = "";
    private String myName = "User";

    private DatagramSocket udpSocket;
    private ServerSocket tcpServer;
    private WifiManager.MulticastLock multicastLock;
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final ExecutorService scanPool = Executors.newFixedThreadPool(64);

    @PluginMethod
    public void startService(PluginCall call) {
        myDeviceId = call.getString("deviceId", "dev-" + System.currentTimeMillis());
        myName = call.getString("name", "User");

        if (!isRunning) {
            isRunning = true;
            acquireMulticastLock();
            startUdpListener();
            startTcpServer();
        }
        broadcastPresence();
        runSubnetTcpScan();

        JSObject ret = new JSObject();
        ret.put("ip", getLocalIpAddress());
        call.resolve(ret);
    }

    @PluginMethod
    public void updateName(PluginCall call) {
        myName = call.getString("name", myName);
        broadcastPresence();
        runSubnetTcpScan();
        call.resolve();
    }

    @PluginMethod
    public void scanPeers(PluginCall call) {
        executor.execute(() -> {
            broadcastPresence();
            runSubnetTcpScan();
        });
        JSObject ret = new JSObject();
        ret.put("ip", getLocalIpAddress());
        call.resolve(ret);
    }

    @PluginMethod
    public void connectManualIp(PluginCall call) {
        String targetIp = call.getString("ip");
        if (targetIp == null || targetIp.trim().isEmpty()) {
            call.reject("Invalid IP");
            return;
        }
        final String cleanIp = targetIp.trim();
        executor.execute(() -> {
            boolean ok = probeIp(cleanIp, 2000);
            if (ok) {
                call.resolve();
            } else {
                call.reject("Device not found at " + cleanIp);
            }
        });
    }

    @PluginMethod
    public void sendPacket(PluginCall call) {
        String targetIp = call.getString("ip");
        String payload = call.getString("payload");
        if (targetIp == null || payload == null) {
            call.reject("Missing ip or payload");
            return;
        }
        final String cleanPayload = payload.replace("\n", "").replace("\r", "");
        executor.execute(() -> {
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress(targetIp, TCP_PORT), 4000);
                socket.setSoTimeout(10000);
                OutputStream out = socket.getOutputStream();
                out.write((cleanPayload + "\n").getBytes(StandardCharsets.UTF_8));
                out.flush();
                call.resolve();
            } catch (Exception e) {
                call.reject("Send failed: " + e.getMessage());
            }
        });
    }

    private void acquireMulticastLock() {
        try {
            WifiManager wifi = (WifiManager) getContext().getApplicationContext().getSystemService(Context.WIFI_SERVICE);
            if (wifi != null) {
                multicastLock = wifi.createMulticastLock("localMeshLock");
                multicastLock.setReferenceCounted(true);
                multicastLock.acquire();
            }
        } catch (Exception ignored) {}
    }

    private String buildHelloJson() {
        JSObject info = new JSObject();
        info.put("__meshHello", true);
        info.put("deviceId", myDeviceId);
        info.put("name", myName);
        info.put("ip", getLocalIpAddress());
        return info.toString();
    }

    private void broadcastPresence() {
        executor.execute(() -> {
            try {
                byte[] data = buildHelloJson().getBytes(StandardCharsets.UTF_8);
                DatagramSocket sendSock = new DatagramSocket();
                sendSock.setBroadcast(true);

                Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
                while (interfaces != null && interfaces.hasMoreElements()) {
                    NetworkInterface ni = interfaces.nextElement();
                    if (ni.isLoopback() || !ni.isUp()) continue;
                    for (InterfaceAddress ia : ni.getInterfaceAddresses()) {
                        InetAddress broadcast = ia.getBroadcast();
                        if (broadcast != null) {
                            try {
                                sendSock.send(new DatagramPacket(data, data.length, broadcast, UDP_PORT));
                            } catch (Exception ignored) {}
                        }
                    }
                }
                try {
                    sendSock.send(new DatagramPacket(data, data.length, InetAddress.getByName("255.255.255.255"), UDP_PORT));
                } catch (Exception ignored) {}
                sendSock.close();
            } catch (Exception ignored) {}
        });
    }

    // Hotspot aur Router dono par 100% peer dhundhne ke liye parallel TCP subnet scan
    private void runSubnetTcpScan() {
        executor.execute(() -> {
            List<String> localIps = getWifiAndApIps();
            Set<String> scannedSubnets = new HashSet<>();

            for (String myIp : localIps) {
                int lastDot = myIp.lastIndexOf('.');
                if (lastDot == -1) continue;
                String prefix = myIp.substring(0, lastDot + 1);
                if (scannedSubnets.contains(prefix)) continue;
                scannedSubnets.add(prefix);

                for (int i = 1; i <= 254; i++) {
                    final String candidateIp = prefix + i;
                    if (candidateIp.equals(myIp)) continue;
                    scanPool.execute(() -> probeIp(candidateIp, 260));
                }
            }
        });
    }

    private boolean probeIp(String targetIp, int timeoutMs) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(targetIp, TCP_PORT), timeoutMs);
            socket.setSoTimeout(1200);
            OutputStream out = socket.getOutputStream();
            out.write((buildHelloJson() + "\n").getBytes(StandardCharsets.UTF_8));
            out.flush();

            BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            String reply = reader.readLine();
            if (reply != null && reply.contains("__meshHello")) {
                JSObject peer = new JSObject(reply);
                String peerId = peer.getString("deviceId");
                if (peerId != null && !peerId.equals(myDeviceId)) {
                    peer.put("ip", targetIp);
                    notifyListeners("peerFound", peer);
                    return true;
                }
            }
        } catch (Exception ignored) {}
        return false;
    }

    private void startUdpListener() {
        executor.execute(() -> {
            try {
                udpSocket = new DatagramSocket(null);
                udpSocket.setReuseAddress(true);
                udpSocket.bind(new InetSocketAddress(UDP_PORT));
                udpSocket.setBroadcast(true);

                byte[] buf = new byte[4096];
                while (isRunning) {
                    DatagramPacket packet = new DatagramPacket(buf, buf.length);
                    udpSocket.receive(packet);
                    String msg = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8);
                    try {
                        JSObject peer = new JSObject(msg);
                        String peerId = peer.getString("deviceId");
                        if (peerId != null && !peerId.equals(myDeviceId)) {
                            peer.put("ip", packet.getAddress().getHostAddress());
                            notifyListeners("peerFound", peer);
                        }
                    } catch (Exception ignored) {}
                }
            } catch (Exception ignored) {}
        });
    }

    private void startTcpServer() {
        executor.execute(() -> {
            try {
                tcpServer = new ServerSocket();
                tcpServer.setReuseAddress(true);
                tcpServer.bind(new InetSocketAddress(TCP_PORT));
                while (isRunning) {
                    Socket client = tcpServer.accept();
                    executor.execute(() -> handleClient(client));
                }
            } catch (Exception ignored) {}
        });
    }

    private void handleClient(Socket client) {
        try {
            client.setSoTimeout(15000);
            BufferedReader reader = new BufferedReader(new InputStreamReader(client.getInputStream(), StandardCharsets.UTF_8), 65536);
            String line = reader.readLine();
            if (line != null && !line.isEmpty()) {
                String senderIp = client.getInetAddress().getHostAddress();
                if (line.contains("\"__meshHello\"")) {
                    try {
                        JSObject peer = new JSObject(line);
                        String peerId = peer.getString("deviceId");
                        if (peerId != null && !peerId.equals(myDeviceId)) {
                            peer.put("ip", senderIp);
                            notifyListeners("peerFound", peer);
                        }
                        OutputStream out = client.getOutputStream();
                        out.write((buildHelloJson() + "\n").getBytes(StandardCharsets.UTF_8));
                        out.flush();
                    } catch (Exception ignored) {}
                } else {
                    JSObject data = new JSObject();
                    data.put("senderIp", senderIp);
                    data.put("payload", line);
                    notifyListeners("packetReceived", data);
                }
            }
        } catch (Exception ignored) {
        } finally {
            try { client.close(); } catch (Exception ignored) {}
        }
    }

    // Sirf Wi-Fi (wlan) aur Hotspot (ap/swlan) ka IP pehle pick karein, mobile data (rmnet) nahi
    private List<String> getWifiAndApIps() {
        List<String> priorityIps = new ArrayList<>();
        List<String> fallbackIps = new ArrayList<>();
        try {
            Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
            while (interfaces != null && interfaces.hasMoreElements()) {
                NetworkInterface ni = interfaces.nextElement();
                if (ni.isLoopback() || !ni.isUp()) continue;
                String name = ni.getName().toLowerCase();
                boolean isWifiOrAp = name.contains("wlan") || name.contains("ap") || name.contains("wifi") || name.contains("eth") || name.contains("rndis");
                boolean isCellular = name.contains("rmnet") || name.contains("ccmni") || name.contains("pdp") || name.contains("tun");

                Enumeration<InetAddress> addrs = ni.getInetAddresses();
                while (addrs.hasMoreElements()) {
                    InetAddress addr = addrs.nextElement();
                    if (addr instanceof Inet4Address && !addr.isLoopbackAddress()) {
                        String ip = addr.getHostAddress();
                        if (isWifiOrAp) {
                            priorityIps.add(ip);
                        } else if (!isCellular) {
                            fallbackIps.add(ip);
                        }
                    }
                }
            }
        } catch (Exception ignored) {}
        priorityIps.addAll(fallbackIps);
        return priorityIps;
    }

    private String getLocalIpAddress() {
        List<String> ips = getWifiAndApIps();
        return ips.isEmpty() ? "0.0.0.0" : ips.get(0);
    }

    @Override
    protected void handleOnDestroy() {
        isRunning = false;
        try { if (udpSocket != null) udpSocket.close(); } catch (Exception ignored) {}
        try { if (tcpServer != null) tcpServer.close(); } catch (Exception ignored) {}
        try { if (multicastLock != null && multicastLock.isHeld()) multicastLock.release(); } catch (Exception ignored) {}
        super.handleOnDestroy();
    }
}