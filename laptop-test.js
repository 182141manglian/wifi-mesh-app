const dgram = require('dgram');
const net = require('net');
const os = require('os');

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
const MY_HELLO = JSON.stringify({
  _meshHello: true,
  deviceId: 'dev_laptop_test',
  name: 'Laptop Test',
  ip: MY_IP
});

// Phone ko TCP 45455 par wapas Hello bhejne ka function
function sendTcpHello(targetIp) {
  if (!targetIp || targetIp === MY_IP) return;
  const client = new net.Socket();
  client.setTimeout(2000);
  client.connect(TCP_PORT, targetIp, () => {
    client.write(MY_HELLO + '\n');
    console.log(`[Reply] Laptop ne ${targetIp}:${TCP_PORT} par Hello bhej diya!`);
    client.end();
  });
  client.on('error', (err) => {
    console.log(`[TCP Reply Error] ${targetIp}: ${err.message}`);
  });
}

// 1. UDP Server (Port 45454)
const udpServer = dgram.createSocket('udp4');
udpServer.on('message', (msg, rinfo) => {
  const text = msg.toString().trim();
  console.log(`[UDP] ${rinfo.address} se mila: ${text}`);
  if (rinfo.address !== MY_IP) {
    // UDP par turant reply
    const replyBuf = Buffer.from(MY_HELLO);
    udpServer.send(replyBuf, 0, replyBuf.length, UDP_PORT, rinfo.address);
    // Saath mein TCP par bhi reply
    sendTcpHello(rinfo.address);
  }
});

udpServer.bind(UDP_PORT, () => {
  udpServer.setBroadcast(true);
  console.log(`✅ Laptop Test Ready | IP: ${MY_IP} | UDP: ${UDP_PORT} | TCP: ${TCP_PORT}`);
});

// 2. TCP Server (Port 45455)
const tcpServer = net.createServer((socket) => {
  const remoteIp = (socket.remoteAddress || '').replace('::ffff:', '');
  console.log(`[TCP] Android juda: ${remoteIp}`);

  socket.on('data', (data) => {
    const text = data.toString().trim();
    console.log(`[TCP Message] ${remoteIp}: ${text}`);

    // Usi socket par turant reply bhejein
    socket.write(MY_HELLO + '\n');

    // Aur phone ke TCP server par bhi Hello bhejein
    if (text.includes('_meshHello')) {
      sendTcpHello(remoteIp);
    }
  });

  socket.on('error', () => {});
});

tcpServer.listen(TCP_PORT, '0.0.0.0');