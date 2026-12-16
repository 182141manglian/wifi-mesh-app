package com.localmesh.comm;

import android.Manifest;
import android.content.pm.PackageManager;
import android.os.Bundle;
import androidx.core.app.ActivityCompat;
import androidx.core.content.ContextCompat;
import com.getcapacitor.BridgeActivity;

public class MainActivity extends BridgeActivity {
    @Override
    public void onCreate(Bundle savedInstanceState) {
        registerPlugin(LocalMeshPlugin.class);
        super.onCreate(savedInstanceState);

        String[] perms = { Manifest.permission.RECORD_AUDIO, Manifest.permission.CAMERA };
        boolean needReq = false;
        for (String p : perms) {
            if (ContextCompat.checkSelfPermission(this, p) != PackageManager.PERMISSION_GRANTED) {
                needReq = true;
            }
        }
        if (needReq) {
            ActivityCompat.requestPermissions(this, perms, 101);
        }
    }
}