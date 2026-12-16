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
        if (targetIp == null || payload == null)