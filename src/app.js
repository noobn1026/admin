const express = require('express');
const mongoose = require('mongoose');
const cors = require('cors');
const dotenv = require('dotenv');
const axios = require('axios');

dotenv.config();

const app = express();

// Test endpoint
app.get('/api/test', (req, res) => {
  res.json({ 
    message: 'API is working', 
    time: new Date().toISOString(),
    note: 'Your backend is running!'
  });
});

// Middleware
app.use(cors());
app.use(express.json({ limit: '50mb' }));
app.use(express.urlencoded({ extended: true, limit: '50mb' }));

// Database connection
mongoose.connect(process.env.MONGODB_URI)
.then(() => console.log('MongoDB connected'))
.catch(err => {
    console.error('MongoDB connection error:', err);
    if (err.message.includes('ECONNREFUSED')) {
        console.error('DNS/Network Block detected. Check whitelist or use Standard String.');
    }
});

// ========== PROXY STREAM ROUTE (PASSTHROUGH ONLY) ==========
const activeConnections = new Map();
const fetchingUrls = new Set();

function killStream(mac, channelId) {
  const key = `${mac}_${channelId}`;
  if (activeConnections.has(key)) {
    const conn = activeConnections.get(key);
    console.log(`🪓 Force killing stream for MAC: ${mac}, Channel: ${channelId}`);

    if (conn.stream && typeof conn.stream.destroy === 'function') {
      try { conn.stream.destroy(); } catch (e) {}
    }
    if (conn.res && !conn.res.writableEnded) {
      try { conn.res.end(); } catch (e) {}
    }

    activeConnections.delete(key);
    console.log(`✅ Stream killed for ${key}`);
    return true;
  }
  return false;
}

app.delete('/api/proxy/stream/:mac/:channelId', (req, res) => {
  const { mac, channelId } = req.params;
  const killed = killStream(mac, channelId);
  res.json({ success: killed, message: killed ? 'Stream terminated' : 'Stream not found' });
});

// Main proxy stream endpoint - PASSTHROUGH ONLY
app.get('/api/proxy/stream', async (req, res) => {
    let response = null;
    let connectionKey = null;
    
    try {
        let { url, mac, channelId } = req.query;
        
        console.log('📥 Proxy request received:', { 
            url: url ? url.substring(0, 100) + '...' : 'missing',
            mac: mac || 'missing',
            channelId: channelId || 'missing'
        });
        
        if (!url) {
            return res.status(400).json({ error: 'URL is required' });
        }

        const decodedUrl = decodeURIComponent(url);
        
        if (!channelId || channelId === 'undefined') {
            const match = decodedUrl.match(/stream=(\d+)/) || decodedUrl.match(/\/(\d+)(?:\.ts)?$/);
            channelId = match ? match[1] : 'unknown';
        }

        if (!mac || mac === 'undefined') {
            const macMatch = decodedUrl.match(/mac=([^&]+)/);
            mac = macMatch ? macMatch[1] : 'unknown';
        }

        if (mac && mac !== 'unknown' && channelId && channelId !== 'unknown') {
            killStream(mac, channelId);
            await new Promise(resolve => setTimeout(resolve, 500));
        }

        const urlKey = decodedUrl.split('?')[0];
        if (fetchingUrls.has(urlKey)) {
            return res.status(429).json({ error: 'Duplicate stream request' });
        }
        fetchingUrls.add(urlKey);
        setTimeout(() => fetchingUrls.delete(urlKey), 3000);

        let host;
        try {
            host = new URL(decodedUrl).host;
        } catch (e) {
            fetchingUrls.delete(urlKey);
            return res.status(400).json({ error: 'Invalid URL' });
        }

        const headers = {
            'User-Agent': 'Lavf53.32.100',
            'Accept': '*/*',
            'Accept-Encoding': 'identity',
            'Connection': 'keep-alive',
            'Host': host
        };

        response = await axios({
            method: 'GET',
            url: decodedUrl,
            headers,
            responseType: 'stream',
            timeout: 30000,
            maxRedirects: 5,
            validateStatus: (status) => status < 500
        });

        console.log('📥 Response status:', response.status);

        connectionKey = `${mac}_${channelId}`;
        
        // ===== PASSTHROUGH ONLY =====
        console.log('📦 Passthrough mode');
        
        const responseHeaders = {
            'Content-Type': response.headers['content-type'] || 'video/mp2t',
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
            'Connection': 'close'
        };
        
        res.set(responseHeaders);
        
        activeConnections.set(connectionKey, {
            stream: response.data,
            res: res,
            timestamp: Date.now()
        });
        
        response.data.pipe(res);
        
        response.data.on('end', () => {
            activeConnections.delete(connectionKey);
            fetchingUrls.delete(urlKey);
        });
        
        response.data.on('error', (err) => {
            console.error('Stream error:', err.message);
            activeConnections.delete(connectionKey);
            fetchingUrls.delete(urlKey);
        });
        
        res.on('close', () => {
            try { response.data.destroy(); } catch (e) {}
            activeConnections.delete(connectionKey);
            fetchingUrls.delete(urlKey);
        });

    } catch (error) {
        console.error('❌ Proxy error:', error.message);
        if (!res.headersSent) {
            res.status(500).json({ error: 'Streaming failed: ' + error.message });
        }
    }
});

app.get('/api/proxy/test', (req, res) => {
    res.json({ message: 'Proxy route is working' });
});

// Routes
app.use('/api/auth', require('./routes/auth'));
app.use('/api/admin', require('./routes/admin'));
app.use('/api/playlists', require('./routes/playlists'));
app.use('/api/customers', require('./routes/customers'));
app.use('/api/channels', require('./routes/channels'));
app.use('/api/fast-sync', require('./routes/fastSync'));

// Token refresh
const tokenRefreshService = require('./services/tokenRefreshService');
app.use('/api/admin/token', require('./routes/tokenRoutes'));

setInterval(async () => {
  console.log('⏰ Running scheduled token refresh...');
  try { await tokenRefreshService.refreshAllPlaylists(); } 
  catch (error) { console.error('Token refresh failed:', error); }
}, 6 * 60 * 60 * 1000);

setTimeout(() => {
  tokenRefreshService.refreshAllPlaylists().catch(console.error);
}, 10000);

// Error handling
app.use((err, req, res, next) => {
  console.error(err.stack);
  res.status(500).json({ success: false, message: 'Something went wrong!' });
});

const PORT = process.env.PORT || 5000;
app.listen(PORT, () => {
  console.log(`Server running on port ${PORT}`);
});

app.get('/api/debug/data', async (req, res) => {
    try {
        const Playlist = require('./models/Playlist');
        const Customer = require('./models/Customer');
        const User = require('./models/User');
        
        const playlists = await Playlist.find().populate('owner', 'username');
        const customers = await Customer.find().populate('playlists');
        const users = await User.find().select('-password');
        
        res.json({
            success: true,
            counts: {
                playlists: playlists.length,
                customers: customers.length,
                users: users.length
            },
            data: {
                playlists: playlists.map(p => ({ id: p._id, name: p.name, owner: p.owner?.username })),
                customers: customers.map(c => ({ id: c._id, name: c.name, playlists: c.playlists?.length })),
                users: users.map(u => ({ id: u._id, username: u.username, role: u.role }))
            }
        });
    } catch (error) {
        res.json({ success: false, error: error.message });
    }
});

module.exports = app;
