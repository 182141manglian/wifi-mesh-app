package com.localmesh.comm;

import android.Manifest;
import android.content.pm.PackageManager;
import android.os.Build;
import android.os.Bundle;
import android.view.WindowManager;

import androidx.core.app.ActivityCompat;
import androidx.core.content.ContextCompat;

import com.getcapacitor.BridgeActivity;

import java.util.ArrayList;
import java.util.List;

public class MainActivity extends BridgeActivity {
    private static final int REQ_RUNTIME_PERMISSIONS = 101;
    private static final String PERM_ACCESS_LOCAL_NETWORK = "android.permission.ACCESS_LOCAL_NETWORK";

    @Override
    public void onCreate(Bundle savedInstanceState) {
        // Custom Capacitor plugins must be registered BEFORE super.onCreate()
        registerPlugin(LocalMeshPlugin.class);
        super.onCreate(savedInstanceState);

        // Keep screen awake so One UI / Doze does not throttle WebView or sockets during drills
        getWindow().addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON);

        requestNeededPermissions();
    }

    private void requestNeededPermissions() {
        List<String> perms = new ArrayList<>();
        perms.add(Manifest.permission.RECORD_AUDIO);
        perms.add(Manifest.permission.CAMERA);
        // Android 12+ requires requesting FINE and COARSE location together
        perms.add(Manifest.permission.ACCESS_FINE_LOCATION);
        perms.add(Manifest.permission.ACCESS_COARSE_LOCATION);

        if (Build.VERSION.SDK_INT >= 33) {
            perms.add(Manifest.permission.NEARBY_WIFI_DEVICES);
        }
        // Android 17 (API 37+) blocks local LAN sockets unless granted at runtime
        if (Build.VERSION.SDK_INT >= 37 && getApplicationInfo().targetSdkVersion >= 37) {
            perms.add(PERM_ACCESS_LOCAL_NETWORK);
        }

        List<String> toRequest = new ArrayList<>();
        for (String p : perms) {
            if (ContextCompat.checkSelfPermission(this, p) != PackageManager.PERMISSION_GRANTED) {
                toRequest.add(p);
            }
        }
        if (!toRequest.isEmpty()) {
            ActivityCompat.requestPermissions(
                    this,
                    toRequest.toArray(new String[0]),
                    REQ_RUNTIME_PERMISSIONS
            );
        }
    }
}