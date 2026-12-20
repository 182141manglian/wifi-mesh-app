const dgram = require('dgram');
const net = require('net');
const os = require('os');
const readline = require('readline');

const UDP_PORT = 45454;
const TCP_PORT = 45455;

function getLocalIP() {
  const nets = os.networkInterfaces();
  for (const name of Object.keys(nets)) {
    for (const iface of nets[name]) {
      if (iface.family === 'IPv4' && !iface.internal) {
        return iface.address;
      }
    }
  }
  return '127.0.0.1';
}

const MY_IP = getLocalIP();
const MY_ID = 'dev_laptop_test';
const MY_NAME = 'Laptop Test';

let lastPhoneIp = null;

const MY_HELLO = JSON.stringify({
  __meshHello: true,
  deviceId: MY_ID,
  name: MY_NAME,
  ip: MY_IP
});

function sendTcpData(targetIp, payloadString, label) {
  if (!targetIp || targetIp === MY_IP) return;
  const client = new net.Socket();
  client.setTimeout(3000);
  client.connect(TCP_PORT, targetIp, () => {
    client.write(payloadString + '\n');
    console.log(`[Sent - ${label}] -> ${targetIp}`);
    client.end();
  });
  client.on('error', (err) => {
    console.log(`[TCP Error] ${targetIp}: ${err.message}`);
  });
}

// 1. UDP Server (Port 45454)
const udpServer = dgram.createSocket('udp4');
udpServer.on('message', (msg, rinfo) => {
  if (rinfo.address === MY_IP) return;
  lastPhoneIp = rinfo.address;
  const replyBuf = Buffer.from(MY_HELLO);
  udpServer.send(replyBuf, 0, replyBuf.length, UDP_PORT, rinfo.address);
  sendTcpData(rinfo.address, MY_HELLO, 'Hello');
});

udpServer.bind(UDP_PORT, () => {
  udpServer.setBroadcast(true);
  console.log(`✅ Laptop Test Ready | IP: ${MY_IP}`);
  console.log('💬 Phone connect hone ke baad neeche koi bhi message type karke Enter dabayein:');
});

// 2. TCP Server (Port 45455)
const tcpServer = net.createServer((socket) => {
  const remoteIp = (socket.remoteAddress || '').replace('::ffff:', '');
  if (remoteIp && remoteIp !== MY_IP) lastPhoneIp = remoteIp;

  socket.on('data', (data) => {
    const text = data.toString().trim();
    if (!text) return;

    if (text.includes('__meshHello')) {
      socket.write(MY_HELLO + '\n');
    } else {
      try {
        const parsed = JSON.parse(text);
        if (parsed.type === 'chat') {
          console.log(`\n📩 [${parsed.fromName || remoteIp}]: ${parsed.text}`);
        } else {
          console.log(`\n📩 [Data from ${remoteIp}]: ${text}`);
        }
      } catch {
        console.log(`\n📩 [${remoteIp}]: ${text}`);
      }
    }
  });

  socket.on('error', () => {});
});

tcpServer.listen(TCP_PORT, '0.0.0.0');

// 3. Terminal se Phone par Chat Message bhejne ke liye
const rl = readline.createInterface({
  input: process.stdin,
  output: process.stdout
});

rl.on('line', (input) => {
  const msgText = input.trim();
  if (!msgText) return;

  if (!lastPhoneIp) {
    console.log('⚠️ Abhi koi phone connect nahi hua hai. Pehle phone se Scan ya Connect karein.');
    return;
  }

  const chatPayload = JSON.stringify({
    type: 'chat',
    groupId: null,
    msgId: Date.now(),
    kind: 'text',
    text: msgText,
    media: '',
    fromId: MY_ID,
    fromName: MY_NAME
  });

  sendTcpData(lastPhoneIp, chatPayload, `Chat: "${msgText}"`);
});