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
import java.util.Enumeration;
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

        JSObject ret = new JSObject();
        ret.put("ip", getLocalIpAddress());
        call.resolve(ret);
    }

    @PluginMethod
    public void updateName(PluginCall call) {
        myName = call.getString("name", myName);
        broadcastPresence();
        call.resolve();
    }

    @PluginMethod
    public void scanPeers(PluginCall call) {
        executor.execute(() -> {
            broadcastPresence();
            try { Thread.sleep(400); } catch (Exception ignored) {}
            broadcastPresence();
        });
        call.resolve();
    }

    @PluginMethod
    public void sendPacket(PluginCall call) {
        String targetIp = call.getString("ip");
        String payload = call.getString("payload");
        if (targetIp == null || payload == null) {
            call.reject("Missing ip or payload");
            return;
        }
        executor.execute(() -> {
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress(targetIp, TCP_PORT), 4000);
                OutputStream out = socket.getOutputStream();
                out.write((payload + "\n").getBytes(StandardCharsets.UTF_8));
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

    private void broadcastPresence() {
        executor.execute(() -> {
            try {
                String ip = getLocalIpAddress();
                JSObject info = new JSObject();
                info.put("deviceId", myDeviceId);
                info.put("name", myName);
                info.put("ip", ip);
                byte[] data = info.toString().getBytes(StandardCharsets.UTF_8);

                DatagramSocket sendSock = new DatagramSocket();
                sendSock.setBroadcast(true);

                Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
                while (interfaces.hasMoreElements()) {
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

    private void startUdpListener() {
        executor.execute(() -> {
            try {
                udpSocket = new DatagramSocket(null);
                udpSocket.setReuseAddress(true);
                udpSocket.bind(new InetSocketAddress(UDP_PORT));
                udpSocket.setBroadcast(true);

                byte[] buf = new byte[2048];
                while (isRunning) {
                    DatagramPacket packet = new DatagramPacket(buf, buf.length);
                    udpSocket.receive(packet);
                    String msg = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8);
                    JSObject peer = new JSObject(msg);
                    String peerId = peer.getString("deviceId");

                    if (peerId != null && !peerId.equals(myDeviceId)) {
                        peer.put("ip", packet.getAddress().getHostAddress());
                        notifyListeners("peerFound", peer);
                    }
                }
            } catch (Exception ignored) {}
        });
    }

    private void startTcpServer() {
        executor.execute(() -> {
            try {
                tcpServer = new ServerSocket(TCP_PORT);
                while (isRunning) {
                    Socket client = tcpServer.accept();
                    executor.execute(() -> handleClient(client));
                }
            } catch (Exception ignored) {}
        });
    }

    private void handleClient(Socket client) {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(client.getInputStream(), StandardCharsets.UTF_8))) {
            String line = reader.readLine();
            if (line != null && !line.isEmpty()) {
                JSObject data = new JSObject();
                data.put("senderIp", client.getInetAddress().getHostAddress());
                data.put("payload", line);
                notifyListeners("packetReceived", data);
            }
        } catch (Exception ignored) {
        } finally {
            try { client.close(); } catch (Exception ignored) {}
        }
    }

    private String getLocalIpAddress() {
        try {
            Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
            while (interfaces.hasMoreElements()) {
                NetworkInterface ni = interfaces.nextElement();
                if (ni.isLoopback() || !ni.isUp()) continue;
                Enumeration<InetAddress> addrs = ni.getInetAddresses();
                while (addrs.hasMoreElements()) {
                    InetAddress addr = addrs.nextElement();
                    if (addr instanceof Inet4Address && !addr.isLoopbackAddress()) {
                        return addr.getHostAddress();
                    }
                }
            }
        } catch (Exception ignored) {}
        return "0.0.0.0";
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