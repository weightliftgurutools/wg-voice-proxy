/**
 * WebSocket Proxy Server for xAI Voice Agent API
 * Deploy this to Render to proxy WebSocket connections from browser to xAI
 * 
 * This server:
 * 1. Accepts WebSocket connections from browser
 * 2. Receives ephemeral token from client
 * 3. Connects to xAI WebSocket with Authorization header
 * 4. Proxies messages bidirectionally
 */

const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const cors = require('cors');

const app = express();
app.use(cors({
    origin: ['https://www.weightliftguru.com', 'https://weightliftguru.com'],
    credentials: true
}));
app.use(express.json());

const server = http.createServer(app);

// WebSocket server for browser connections
const wss = new WebSocket.Server({ 
    server,
    path: '/ws-proxy'
});

// Store active proxy connections
const proxyConnections = new Map();

wss.on('connection', (clientWs, req) => {
    const connectionId = `${Date.now()}-${Math.random().toString(36).substr(2, 9)}`;
    console.log(`[Proxy] New client connection: ${connectionId}`);

    let xaiWs = null;
    let isClosing = false;

    // Handle messages from browser client
    clientWs.on('message', async (message) => {
        try {
            const data = JSON.parse(message.toString());

            // First message should contain the ephemeral token
            if (data.type === 'init' && data.token) {
                console.log(`[Proxy] ${connectionId} - Initializing connection with token`);
                
                // Connect to xAI WebSocket with Authorization header
                xaiWs = new WebSocket('wss://api.x.ai/v1/realtime', {
                    headers: {
                        'Authorization': `Bearer ${data.token}`,
                        'Content-Type': 'application/json'
                    }
                });

                xaiWs.on('open', () => {
                    console.log(`[Proxy] ${connectionId} - Connected to xAI`);
                    
                    // Send session config if provided
                    if (data.sessionConfig) {
                        xaiWs.send(JSON.stringify(data.sessionConfig));
                        console.log(`[Proxy] ${connectionId} - Sent session config`);
                    }
                });

                xaiWs.on('message', (xaiMessage) => {
                    // Forward xAI messages to browser client
                    // xAI sends JSON strings, forward as text
                    if (!isClosing && clientWs.readyState === WebSocket.OPEN) {
                        try {
                            // xAI sends messages as strings (JSON)
                            const messageStr = xaiMessage.toString();
                            const msgData = JSON.parse(messageStr);
                            console.log(`[Proxy] ${connectionId} - Received from xAI:`, msgData.type || 'unknown');
                            // Forward as text (not binary) to preserve JSON format
                            clientWs.send(messageStr);
                        } catch (e) {
                            console.log(`[Proxy] ${connectionId} - Received non-JSON message from xAI, forwarding as-is`);
                            // If not JSON, forward as-is (shouldn't happen but handle gracefully)
                            clientWs.send(xaiMessage);
                        }
                    }
                });

                xaiWs.on('error', (error) => {
                    console.error(`[Proxy] ${connectionId} - xAI WebSocket error:`, error);
                    if (!isClosing && clientWs.readyState === WebSocket.OPEN) {
                        clientWs.send(JSON.stringify({
                            type: 'error',
                            message: 'xAI connection error',
                            error: error.message
                        }));
                    }
                });

                xaiWs.on('close', (code, reason) => {
                    console.log(`[Proxy] ${connectionId} - xAI WebSocket closed:`, code, reason.toString());
                    if (!isClosing && clientWs.readyState === WebSocket.OPEN) {
                        clientWs.close(1000, 'xAI connection closed');
                    }
                });

                // Send confirmation to client
                clientWs.send(JSON.stringify({
                    type: 'connected',
                    message: 'Connected to xAI'
                }));

            } else if (xaiWs && xaiWs.readyState === WebSocket.OPEN) {
                // Forward subsequent messages to xAI
                // Client sends messages as JSON strings, ensure we send as string
                try {
                    const messageStr = message.toString();
                    const msgData = JSON.parse(messageStr);
                    console.log(`[Proxy] ${connectionId} - Forwarding message to xAI:`, msgData.type || 'unknown');
                    // Send as string to xAI (xAI expects JSON strings)
                    xaiWs.send(messageStr);
                } catch (e) {
                    console.log(`[Proxy] ${connectionId} - Forwarding message to xAI (non-JSON, sending as-is)`);
                    // If not JSON, send as-is (shouldn't happen but handle gracefully)
                    xaiWs.send(message);
                }
            } else {
                console.warn(`[Proxy] ${connectionId} - Received message before initialization or xAI not connected. xAI readyState:`, xaiWs?.readyState);
            }

        } catch (error) {
            console.error(`[Proxy] ${connectionId} - Error handling message:`, error);
            if (clientWs.readyState === WebSocket.OPEN) {
                clientWs.send(JSON.stringify({
                    type: 'error',
                    message: 'Failed to process message',
                    error: error.message
                }));
            }
        }
    });

    clientWs.on('close', () => {
        console.log(`[Proxy] ${connectionId} - Client disconnected`);
        isClosing = true;
        if (xaiWs) {
            xaiWs.close();
        }
        proxyConnections.delete(connectionId);
    });

    clientWs.on('error', (error) => {
        console.error(`[Proxy] ${connectionId} - Client WebSocket error:`, error);
        isClosing = true;
        if (xaiWs) {
            xaiWs.close();
        }
    });

    proxyConnections.set(connectionId, { clientWs, xaiWs });
});

// Health check endpoint
app.get('/health', (req, res) => {
    res.json({ 
        status: 'ok', 
        activeConnections: proxyConnections.size,
        timestamp: new Date().toISOString()
    });
});

// Root endpoint
app.get('/', (req, res) => {
    res.json({ 
        service: 'xAI WebSocket Proxy',
        status: 'running',
        activeConnections: proxyConnections.size
    });
});

const PORT = process.env.PORT || 3000;

server.listen(PORT, () => {
    console.log(`[Proxy] WebSocket proxy server running on port ${PORT}`);
    console.log(`[Proxy] WebSocket endpoint: ws://localhost:${PORT}/ws-proxy`);
});

// Graceful shutdown
process.on('SIGTERM', () => {
    console.log('[Proxy] SIGTERM received, closing server...');
    wss.close(() => {
        server.close(() => {
            console.log('[Proxy] Server closed');
            process.exit(0);
        });
    });
});

