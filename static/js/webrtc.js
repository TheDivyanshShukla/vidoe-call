class WebRTCVideoCall {
    constructor() {
        this.localVideo = document.getElementById('localVideo');
        this.remoteVideos = document.getElementById('remoteVideos');
        this.startCallBtn = document.getElementById('startCall');
        this.endCallBtn = document.getElementById('endCall');
        this.toggleVideoBtn = document.getElementById('toggleVideo');
        this.toggleAudioBtn = document.getElementById('toggleAudio');
        this.connectionStatus = document.getElementById('connection-status');
        this.userCount = document.getElementById('user-count');
        this.currentUserId = document.getElementById('current-user-id');

        this.localStream = null;
        this.peerConnections = new Map();
        this.websocket = null;
        this.userId = this.generateUserId();
        this.roomId = this.getRoomId();
        this.isVideoEnabled = true;
        this.isAudioEnabled = true;
        this.isConnected = false;
        this.reconnectAttempts = 0;
        this.maxReconnectAttempts = 5;

        this.iceServers = {
            iceServers: [
                { urls: 'stun:stun.l.google.com:19302' },
                { urls: 'stun:stun1.l.google.com:19302' },
                { urls: 'stun:stun2.l.google.com:19302' }
            ]
        };

        // Track connection states
        this.connectionStates = new Map();
        this.pendingConnections = new Set();
        this.allUsers = new Set();
        this.connectedUsers = new Set(); // Users we have successful connections with
        this.syncInterval = null;

        this.init();
    }

    generateUserId() {
        return 'user_' + Math.random().toString(36).substr(2, 9);
    }

    getRoomId() {
        const pathParts = window.location.pathname.split('/');
        return pathParts[pathParts.length - 1] || 'default';
    }

    async init() {
        this.currentUserId.textContent = this.userId;
        this.setupEventListeners();
        await this.connectWebSocket();
        this.startPeriodicSync();
    }

    setupEventListeners() {
        this.startCallBtn.addEventListener('click', () => this.startCall());
        this.endCallBtn.addEventListener('click', () => this.endCall());
        this.toggleVideoBtn.addEventListener('click', () => this.toggleVideo());
        this.toggleAudioBtn.addEventListener('click', () => this.toggleAudio());

        // Handle page visibility changes
        document.addEventListener('visibilitychange', () => {
            if (document.hidden) {
                console.log('Page hidden, pausing video processing');
            } else {
                console.log('Page visible, resuming video processing');
                this.checkAndRestoreConnections();
            }
        });
    }

    async connectWebSocket() {
        const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        const wsUrl = `${protocol}//${window.location.host}/ws/${this.roomId}/${this.userId}`;

        try {
            this.websocket = new WebSocket(wsUrl);

            this.websocket.onopen = () => {
                this.isConnected = true;
                this.reconnectAttempts = 0;
                this.updateConnectionStatus('Connected');
                console.log('WebSocket connected');

                // Request current user list and announce presence
                this.sendWebSocketMessage({
                    type: 'get-users',
                    userId: this.userId
                });

                // Announce that we're ready
                setTimeout(() => {
                    this.broadcastConnectionState();
                }, 1000);
            };

            this.websocket.onmessage = (event) => {
                try {
                    const data = JSON.parse(event.data);
                    this.handleWebSocketMessage(data);
                } catch (error) {
                    console.error('Error parsing WebSocket message:', error);
                }
            };

            this.websocket.onclose = () => {
                this.isConnected = false;
                this.updateConnectionStatus('Disconnected');
                console.log('WebSocket disconnected');

                // Stop periodic sync
                this.stopPeriodicSync();

                // Attempt to reconnect
                this.attemptReconnect();
            };

            this.websocket.onerror = (error) => {
                console.error('WebSocket error:', error);
                this.updateConnectionStatus('Error');
            };

        } catch (error) {
            console.error('Failed to connect WebSocket:', error);
            this.updateConnectionStatus('Connection Failed');
            this.attemptReconnect();
        }
    }

    async attemptReconnect() {
        if (this.reconnectAttempts < this.maxReconnectAttempts) {
            this.reconnectAttempts++;
            console.log(`Attempting to reconnect... (${this.reconnectAttempts}/${this.maxReconnectAttempts})`);

            setTimeout(() => {
                if (!this.isConnected) {
                    this.connectWebSocket();
                }
            }, 2000 * this.reconnectAttempts); // Exponential backoff
        } else {
            console.error('Max reconnection attempts reached');
            this.updateConnectionStatus('Connection Failed');
        }
    }

    handleWebSocketMessage(data) {
        console.log('Received WebSocket message:', data.type, data);

        switch (data.type) {
            case 'room-joined':
                this.handleRoomJoined(data);
                break;
            case 'user-joined':
                this.handleUserJoined(data);
                break;
            case 'user-left':
                this.handleUserLeft(data);
                break;
            case 'users-list':
                this.handleUsersList(data);
                break;
            case 'connection-state':
                this.handleConnectionState(data);
                break;
            case 'user-sync':
                this.handleUserSync(data);
                break;
            case 'offer':
                this.handleOffer(data);
                break;
            case 'answer':
                this.handleAnswer(data);
                break;
            case 'ice-candidate':
                this.handleIceCandidate(data);
                break;
            case 'ready-for-call':
                this.handleReadyForCall(data);
                break;
            default:
                console.warn('Unknown message type:', data.type);
        }
    }

    handleRoomJoined(data) {
        this.updateUserCount(data.users.length);
        console.log('Joined room:', data.roomId);
        console.log('Current users in room:', data.users);

        // Update all users set
        this.allUsers.clear();
        data.users.forEach(userId => {
            if (userId !== this.userId) {
                this.allUsers.add(userId);
            }
        });

        // If we have a local stream and there are existing users, connect to them
        if (this.localStream && this.allUsers.size > 0) {
            this.connectToAllUsers();
        }
    }

    handleUsersList(data) {
        console.log('Received users list:', data.users);
        this.updateUserCount(data.users.length);

        // Update all users set
        this.allUsers.clear();
        data.users.forEach(userId => {
            if (userId !== this.userId) {
                this.allUsers.add(userId);
            }
        });

        // If we have a local stream, connect to all users
        if (this.localStream) {
            this.connectToAllUsers();
        }
    }

    handleUserJoined(data) {
        this.updateUserCount(data.users.length);
        console.log('User joined:', data.userId);
        console.log('Updated users in room:', data.users);

        // Add to all users set
        if (data.userId !== this.userId) {
            this.allUsers.add(data.userId);
        }

        // Only create connection if we have a local stream and it's not ourselves
        if (this.localStream && data.userId !== this.userId) {
            this.createPeerConnection(data.userId);

            // Use deterministic negotiation: lower user ID creates offer
            if (this.userId < data.userId) {
                console.log(`I (${this.userId}) will create offer for new user ${data.userId}`);
                setTimeout(() => this.createOffer(data.userId), 200);
            }
        } else if (data.userId !== this.userId) {
            // Otherwise, add to pending connections
            this.pendingConnections.add(data.userId);
        }
    }

    connectToAllUsers() {
        console.log('Connecting to all users:', Array.from(this.allUsers));

        this.allUsers.forEach(userId => {
            if (!this.peerConnections.has(userId)) {
                this.createPeerConnection(userId);

                // Use deterministic negotiation: lower user ID creates offer
                if (this.userId < userId) {
                    console.log(`I (${this.userId}) will create offer for ${userId}`);
                    setTimeout(() => this.createOffer(userId), 100);
                }
            }
        });

        // Clear pending connections
        this.pendingConnections.clear();
    }

    checkAndRestoreConnections() {
        console.log('Checking and restoring connections...');
        if (this.localStream && this.allUsers.size > 0) {
            // Check for any missing connections and restore them
            this.allUsers.forEach(userId => {
                if (!this.peerConnections.has(userId)) {
                    console.log(`Restoring connection to ${userId}`);
                    this.createPeerConnection(userId);
                    if (this.userId < userId) {
                        setTimeout(() => this.createOffer(userId), 100);
                    }
                }
            });
        }
    }

    startPeriodicSync() {
        console.log('Starting periodic sync...');
        this.syncInterval = setInterval(() => {
            this.broadcastConnectionState();
            this.verifyAndRepairConnections();
        }, 3000); // Every 3 seconds as requested
    }

    stopPeriodicSync() {
        if (this.syncInterval) {
            clearInterval(this.syncInterval);
            this.syncInterval = null;
            console.log('Periodic sync stopped');
        }
    }

    broadcastConnectionState() {
        if (!this.isConnected || !this.websocket) return;

        const state = {
            type: 'connection-state',
            userId: this.userId,
            hasMedia: !!this.localStream,
            connectedUsers: Array.from(this.connectedUsers),
            allUsers: Array.from(this.allUsers),
            timestamp: Date.now()
        };

        this.sendWebSocketMessage(state);
    }

    verifyAndRepairConnections() {
        console.log('Verifying and repairing connections...');

        // Check if we should have connections but don't
        if (this.localStream && this.allUsers.size > 0) {
            this.allUsers.forEach(userId => {
                const connection = this.peerConnections.get(userId);

                // If no connection exists, create one
                if (!connection) {
                    console.log(`Creating missing connection to ${userId}`);
                    this.createPeerConnection(userId);
                    if (this.userId < userId) {
                        setTimeout(() => this.createOffer(userId), 100);
                    }
                }
                // If connection exists but is failed, reconnect
                else if (connection.connectionState === 'failed' ||
                         connection.connectionState === 'disconnected') {
                    console.log(`Reconnecting to failed user ${userId}`);
                    this.reconnectToUser(userId);
                }
            });
        }

        // Clean up connections to users who are no longer in the room
        this.peerConnections.forEach((connection, userId) => {
            if (!this.allUsers.has(userId)) {
                console.log(`Cleaning up connection to user who left: ${userId}`);
                connection.close();
                this.peerConnections.delete(userId);
                this.connectionStates.delete(userId);
                this.connectedUsers.delete(userId);
                this.removeRemoteVideo(userId);
            }
        });
    }

    handleUserLeft(data) {
        this.updateUserCount(data.users.length);
        console.log('User left:', data.userId);

        // Remove from all users set
        this.allUsers.delete(data.userId);
        this.pendingConnections.delete(data.userId);
        this.connectedUsers.delete(data.userId);

        if (this.peerConnections.has(data.userId)) {
            this.peerConnections.get(data.userId).close();
            this.peerConnections.delete(data.userId);
            this.connectionStates.delete(data.userId);
            this.removeRemoteVideo(data.userId);
        }
    }

    handleReadyForCall(data) {
        console.log('User is ready for call:', data.userId);

        // If we have a local stream and this user doesn't already have a connection, create one
        if (this.localStream && !this.peerConnections.has(data.userId)) {
            this.createPeerConnection(data.userId);

            // Use deterministic negotiation: lower user ID creates offer
            if (this.userId < data.userId) {
                console.log(`I (${this.userId}) will create offer for ${data.userId}`);
                setTimeout(() => this.createOffer(data.userId), 100);
            }
        }
    }

    handleConnectionState(data) {
        console.log('Received connection state from:', data.userId);

        // Update our knowledge of this user's state
        if (data.hasMedia && !this.allUsers.has(data.userId)) {
            console.log(`Adding user ${data.userId} to all users based on connection state`);
            this.allUsers.add(data.userId);

            // If we have media, connect to this user
            if (this.localStream) {
                this.createPeerConnection(data.userId);
                if (this.userId < data.userId) {
                    setTimeout(() => this.createOffer(data.userId), 100);
                }
            }
        }

        // If this user has different users than we do, sync up
        if (data.allUsers && Array.isArray(data.allUsers)) {
            data.allUsers.forEach(userId => {
                if (userId !== this.userId && !this.allUsers.has(userId)) {
                    console.log(`Adding missing user ${userId} from connection state sync`);
                    this.allUsers.add(userId);

                    if (this.localStream && !this.peerConnections.has(userId)) {
                        this.createPeerConnection(userId);
                        if (this.userId < userId) {
                            setTimeout(() => this.createOffer(userId), 100);
                        }
                    }
                }
            });
        }
    }

    handleUserSync(data) {
        console.log('Received user sync from:', data.userId);
        console.log('Sync users:', data.users);

        // Update our user list based on sync
        if (data.users && Array.isArray(data.users)) {
            data.users.forEach(userId => {
                if (userId !== this.userId && !this.allUsers.has(userId)) {
                    console.log(`Adding missing user ${userId} from user sync`);
                    this.allUsers.add(userId);

                    if (this.localStream && !this.peerConnections.has(userId)) {
                        this.createPeerConnection(userId);
                        if (this.userId < userId) {
                            setTimeout(() => this.createOffer(userId), 100);
                        }
                    }
                }
            });
        }

        // Also trigger a connection state verification
        setTimeout(() => this.verifyAndRepairConnections(), 1000);
    }

    async startCall() {
        try {
            console.log('Starting call...');
            this.localStream = await navigator.mediaDevices.getUserMedia({
                video: {
                    width: { ideal: 1280 },
                    height: { ideal: 720 }
                },
                audio: {
                    echoCancellation: true,
                    noiseSuppression: true
                }
            });

            this.localVideo.srcObject = this.localStream;
            this.startCallBtn.disabled = true;
            this.endCallBtn.disabled = false;

            console.log('Local stream obtained, connecting to all users...');

            // Connect to all users
            this.connectToAllUsers();

            // Also broadcast to all users that we're ready to connect
            this.sendWebSocketMessage({
                type: 'ready-for-call',
                userId: this.userId
            });

            // Trigger immediate connection state broadcast
            setTimeout(() => this.broadcastConnectionState(), 500);

            console.log('Call started successfully');

        } catch (error) {
            console.error('Error accessing media devices:', error);
            alert('Unable to access camera and microphone. Please check permissions.');
        }
    }

    endCall() {
        console.log('Ending call...');

        if (this.localStream) {
            this.localStream.getTracks().forEach(track => track.stop());
            this.localStream = null;
            this.localVideo.srcObject = null;
        }

        this.peerConnections.forEach((connection, userId) => {
            connection.close();
            this.removeRemoteVideo(userId);
        });
        this.peerConnections.clear();
        this.connectionStates.clear();
        this.connectedUsers.clear();

        this.startCallBtn.disabled = false;
        this.endCallBtn.disabled = true;

        console.log('Call ended');
    }

    createPeerConnection(userId) {
        console.log(`Creating peer connection for user: ${userId}`);

        const peerConnection = new RTCPeerConnection(this.iceServers);

        // Initialize connection state
        this.connectionStates.set(userId, {
            isNegotiating: false,
            hasReceivedOffer: false,
            connection: peerConnection
        });

        peerConnection.onicecandidate = (event) => {
            if (event.candidate) {
                this.sendWebSocketMessage({
                    type: 'ice-candidate',
                    target: userId,
                    candidate: event.candidate
                });
            }
        };

        peerConnection.ontrack = (event) => {
            console.log(`Received track from ${userId}:`, event.track.kind);
            this.addRemoteVideo(userId, event.streams[0]);
        };

        peerConnection.onconnectionstatechange = () => {
            console.log(`Connection state with ${userId}:`, peerConnection.connectionState);

            if (peerConnection.connectionState === 'connected') {
                this.connectedUsers.add(userId);
                console.log(`Successfully connected to ${userId}. Total connections: ${this.connectedUsers.size}`);
            } else if (peerConnection.connectionState === 'failed' || peerConnection.connectionState === 'disconnected') {
                this.connectedUsers.delete(userId);
                console.log(`Connection to ${userId} failed, attempting to reconnect...`);
                setTimeout(() => this.reconnectToUser(userId), 2000);
            }
        };

        peerConnection.oniceconnectionstatechange = () => {
            console.log(`ICE connection state with ${userId}:`, peerConnection.iceConnectionState);
        };

        if (this.localStream) {
            this.localStream.getTracks().forEach(track => {
                peerConnection.addTrack(track, this.localStream);
            });
        }

        this.peerConnections.set(userId, peerConnection);
        console.log(`Peer connection created for ${userId}`);
    }

    async reconnectToUser(userId) {
        if (this.localStream && this.allUsers.has(userId)) {
            console.log(`Reconnecting to user: ${userId}`);

            // Close existing connection
            if (this.peerConnections.has(userId)) {
                this.peerConnections.get(userId).close();
                this.peerConnections.delete(userId);
                this.connectionStates.delete(userId);
                this.connectedUsers.delete(userId);
            }

            // Create new connection
            this.createPeerConnection(userId);

            // Use deterministic negotiation
            if (this.userId < userId) {
                setTimeout(() => this.createOffer(userId), 100);
            }
        }
    }

    async handleNegotiationNeeded(userId) {
        const state = this.connectionStates.get(userId);
        if (!state || state.isNegotiating) return;

        state.isNegotiating = true;
        try {
            await this.createOffer(userId);
        } finally {
            state.isNegotiating = false;
        }
    }

    async createOffer(userId) {
        try {
            const peerConnection = this.peerConnections.get(userId);
            if (!peerConnection) {
                console.error('No peer connection found for user:', userId);
                return;
            }

            const state = this.connectionStates.get(userId);
            if (state && (state.isNegotiating || state.hasReceivedOffer)) {
                console.log(`Skipping offer creation for ${userId} - negotiation in progress or offer already received`);
                return;
            }

            console.log(`Creating offer for user: ${userId}`);
            const offer = await peerConnection.createOffer();
            await peerConnection.setLocalDescription(offer);

            this.sendWebSocketMessage({
                type: 'offer',
                target: userId,
                offer: offer
            });

            console.log(`Offer sent to user: ${userId}`);
        } catch (error) {
            console.error('Error creating offer:', error);
            const state = this.connectionStates.get(userId);
            if (state) state.isNegotiating = false;
        }
    }

    async handleOffer(data) {
        try {
            console.log(`Received offer from user: ${data.from}`);
            let peerConnection = this.peerConnections.get(data.from);

            if (!peerConnection) {
                console.log(`Creating new peer connection for user: ${data.from}`);
                this.createPeerConnection(data.from);
                peerConnection = this.peerConnections.get(data.from);
            }

            const state = this.connectionStates.get(data.from);
            if (state) {
                state.hasReceivedOffer = true;
                state.isNegotiating = true;
            }

            await peerConnection.setRemoteDescription(new RTCSessionDescription(data.offer));
            const answer = await peerConnection.createAnswer();
            await peerConnection.setLocalDescription(answer);

            this.sendWebSocketMessage({
                type: 'answer',
                target: data.from,
                answer: answer
            });

            console.log(`Answer sent to user: ${data.from}`);

            if (state) {
                state.isNegotiating = false;
            }
        } catch (error) {
            console.error('Error handling offer:', error);
            const state = this.connectionStates.get(data.from);
            if (state) {
                state.isNegotiating = false;
            }
        }
    }

    async handleAnswer(data) {
        try {
            const peerConnection = this.peerConnections.get(data.from);
            const state = this.connectionStates.get(data.from);

            if (peerConnection) {
                console.log(`Received answer from user: ${data.from}`);
                await peerConnection.setRemoteDescription(new RTCSessionDescription(data.answer));
                if (state) {
                    state.isNegotiating = false;
                }
            }
        } catch (error) {
            console.error('Error handling answer:', error);
            const state = this.connectionStates.get(data.from);
            if (state) {
                state.isNegotiating = false;
            }
        }
    }

    async handleIceCandidate(data) {
        try {
            const peerConnection = this.peerConnections.get(data.from);
            if (peerConnection) {
                await peerConnection.addIceCandidate(new RTCIceCandidate(data.candidate));
            }
        } catch (error) {
            console.error('Error handling ICE candidate:', error);
        }
    }

    addRemoteVideo(userId, stream) {
        let remoteVideo = document.getElementById(`remote-${userId}`);
        if (!remoteVideo) {
            remoteVideo = document.createElement('div');
            remoteVideo.id = `remote-${userId}`;
            remoteVideo.className = 'remote-video';

            const video = document.createElement('video');
            video.autoplay = true;
            video.playsInline = true;

            const label = document.createElement('div');
            label.className = 'video-label';
            label.textContent = userId;

            remoteVideo.appendChild(video);
            remoteVideo.appendChild(label);
            this.remoteVideos.appendChild(remoteVideo);
        }

        const videoElement = remoteVideo.querySelector('video');
        videoElement.srcObject = stream;
    }

    removeRemoteVideo(userId) {
        const remoteVideo = document.getElementById(`remote-${userId}`);
        if (remoteVideo) {
            remoteVideo.remove();
        }
    }

    toggleVideo() {
        if (this.localStream) {
            const videoTrack = this.localStream.getVideoTracks()[0];
            if (videoTrack) {
                videoTrack.enabled = !videoTrack.enabled;
                this.isVideoEnabled = videoTrack.enabled;
                this.toggleVideoBtn.textContent = this.isVideoEnabled ? 'Disable Video' : 'Enable Video';
            }
        }
    }

    toggleAudio() {
        if (this.localStream) {
            const audioTrack = this.localStream.getAudioTracks()[0];
            if (audioTrack) {
                audioTrack.enabled = !audioTrack.enabled;
                this.isAudioEnabled = audioTrack.enabled;
                this.toggleAudioBtn.textContent = this.isAudioEnabled ? 'Disable Audio' : 'Enable Audio';
            }
        }
    }

    sendWebSocketMessage(message) {
        if (this.websocket && this.websocket.readyState === WebSocket.OPEN) {
            this.websocket.send(JSON.stringify(message));
        }
    }

    updateConnectionStatus(status) {
        this.connectionStatus.textContent = status;
        this.connectionStatus.className = `status-indicator ${status.toLowerCase()}`;
    }

    updateUserCount(count) {
        this.userCount.textContent = `Users in room: ${count}`;
    }
}

// Initialize the application when the page loads
document.addEventListener('DOMContentLoaded', () => {
    new WebRTCVideoCall();
});

// Handle page visibility changes
document.addEventListener('visibilitychange', () => {
    if (document.hidden) {
        console.log('Page is hidden');
    } else {
        console.log('Page is visible');
    }
});

// Handle beforeunload to clean up connections
window.addEventListener('beforeunload', () => {
    if (window.webrtcApp && window.webrtcApp.websocket) {
        window.webrtcApp.websocket.close();
    }
});