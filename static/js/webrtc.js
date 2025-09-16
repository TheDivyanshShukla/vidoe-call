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

        this.iceServers = {
            iceServers: [
                { urls: 'stun:stun.l.google.com:19302' },
                { urls: 'stun:stun1.l.google.com:19302' }
            ]
        };

        // Track negotiation states to prevent race conditions
        this.negotiationStates = new Map();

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
    }

    setupEventListeners() {
        this.startCallBtn.addEventListener('click', () => this.startCall());
        this.endCallBtn.addEventListener('click', () => this.endCall());
        this.toggleVideoBtn.addEventListener('click', () => this.toggleVideo());
        this.toggleAudioBtn.addEventListener('click', () => this.toggleAudio());
    }

    async connectWebSocket() {
        const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        const wsUrl = `${protocol}//${window.location.host}/ws/${this.roomId}/${this.userId}`;

        try {
            this.websocket = new WebSocket(wsUrl);

            this.websocket.onopen = () => {
                this.updateConnectionStatus('Connected');
                console.log('WebSocket connected');
            };

            this.websocket.onmessage = (event) => {
                const data = JSON.parse(event.data);
                this.handleWebSocketMessage(data);
            };

            this.websocket.onclose = () => {
                this.updateConnectionStatus('Disconnected');
                console.log('WebSocket disconnected');
            };

            this.websocket.onerror = (error) => {
                console.error('WebSocket error:', error);
                this.updateConnectionStatus('Error');
            };

        } catch (error) {
            console.error('Failed to connect WebSocket:', error);
            this.updateConnectionStatus('Connection Failed');
        }
    }

    handleWebSocketMessage(data) {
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
        }
    }

    handleRoomJoined(data) {
        this.updateUserCount(data.users.length);
        console.log('Joined room:', data.roomId);
        console.log('Current users in room:', data.users);

        // If we have a local stream and there are existing users, connect to them
        if (this.localStream && data.users.length > 1) {
            data.users.forEach(userId => {
                if (userId !== this.userId && !this.peerConnections.has(userId)) {
                    this.createPeerConnection(userId);

                    // Use deterministic negotiation: lower user ID creates offer
                    if (this.userId < userId) {
                        console.log(`I (${this.userId}) will create offer for existing user ${userId}`);
                        setTimeout(() => this.createOffer(userId), 100);
                    }
                }
            });
        }
    }

    handleUserJoined(data) {
        this.updateUserCount(data.users.length);
        console.log('User joined:', data.userId);
        console.log('Updated users in room:', data.users);

        // Only create connection if we have a local stream and it's not ourselves
        if (this.localStream && data.userId !== this.userId) {
            this.createPeerConnection(data.userId);

            // Use deterministic negotiation: lower user ID creates offer
            if (this.userId < data.userId) {
                console.log(`I (${this.userId}) will create offer for new user ${data.userId}`);
                setTimeout(() => this.createOffer(data.userId), 100);
            }
        } else if (data.userId !== this.userId) {
            // Otherwise, store the user ID to connect when stream is available
            if (!this.pendingConnections) {
                this.pendingConnections = [];
            }
            this.pendingConnections.push(data.userId);
        }
    }

    handleUserLeft(data) {
        this.updateUserCount(data.users.length);
        console.log('User left:', data.userId);

        if (this.peerConnections.has(data.userId)) {
            this.peerConnections.get(data.userId).close();
            this.peerConnections.delete(data.userId);
            this.negotiationStates.delete(data.userId);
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

    async startCall() {
        try {
            this.localStream = await navigator.mediaDevices.getUserMedia({
                video: true,
                audio: true
            });

            this.localVideo.srcObject = this.localStream;
            this.startCallBtn.disabled = true;
            this.endCallBtn.disabled = false;

            // Connect to any pending users that joined before we had a stream
            if (this.pendingConnections && this.pendingConnections.length > 0) {
                this.pendingConnections.forEach(userId => {
                    if (!this.peerConnections.has(userId)) {
                        this.createPeerConnection(userId);

                        // Use deterministic negotiation: lower user ID creates offer
                        if (this.userId < userId) {
                            console.log(`I (${this.userId}) will create offer for ${userId}`);
                            setTimeout(() => this.createOffer(userId), 100);
                        }
                    }
                });
                this.pendingConnections = [];
            }

            // Also broadcast to all users that we're ready to connect
            this.sendWebSocketMessage({
                type: 'ready-for-call',
                userId: this.userId
            });

        } catch (error) {
            console.error('Error accessing media devices:', error);
            alert('Unable to access camera and microphone. Please check permissions.');
        }
    }

    endCall() {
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
        this.negotiationStates.clear();

        this.startCallBtn.disabled = false;
        this.endCallBtn.disabled = true;
    }

    createPeerConnection(userId) {
        const peerConnection = new RTCPeerConnection(this.iceServers);

        // Initialize negotiation state
        this.negotiationStates.set(userId, {
            isNegotiating: false,
            hasReceivedOffer: false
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
            this.addRemoteVideo(userId, event.streams[0]);
        };

        peerConnection.onconnectionstatechange = () => {
            console.log(`Connection state with ${userId}:`, peerConnection.connectionState);
        };

        peerConnection.onnegotiationneeded = async () => {
            const state = this.negotiationStates.get(userId);
            if (state && !state.isNegotiating && !state.hasReceivedOffer) {
                await this.handleNegotiationNeeded(userId);
            }
        };

        if (this.localStream) {
            this.localStream.getTracks().forEach(track => {
                peerConnection.addTrack(track, this.localStream);
            });
        }

        this.peerConnections.set(userId, peerConnection);
    }

    async handleNegotiationNeeded(userId) {
        const state = this.negotiationStates.get(userId);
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

            const state = this.negotiationStates.get(userId);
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
            const state = this.negotiationStates.get(userId);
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

            const state = this.negotiationStates.get(data.from);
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
            const state = this.negotiationStates.get(data.from);
            if (state) {
                state.isNegotiating = false;
            }
        }
    }

    async handleAnswer(data) {
        try {
            const peerConnection = this.peerConnections.get(data.from);
            const state = this.negotiationStates.get(data.from);

            if (peerConnection) {
                console.log(`Received answer from user: ${data.from}`);
                await peerConnection.setRemoteDescription(new RTCSessionDescription(data.answer));
                if (state) {
                    state.isNegotiating = false;
                }
            }
        } catch (error) {
            console.error('Error handling answer:', error);
            const state = this.negotiationStates.get(data.from);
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