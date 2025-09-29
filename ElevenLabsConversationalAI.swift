//
//  ElevenLabsConversationalAI.swift
//  Venora-iOS
//
//  ElevenLabs AI Agent implementation - EXCLUSIVELY for AI agent conversations
//  Used for: Waitlist interviews, onboarding flows, AI coaching sessions
//  NOT for user-to-user conversations
//

import Foundation
import Combine
import ElevenLabs
import AVFoundation // Added for AVAudioPCMBuffer

enum ConversationConfigAdapter {
    // Convert our generic configuration to the SDK-specific configuration
    static func convert(
        _ conversationConfiguration: ConversationConfiguration
    ) -> ConversationConfig {
        let conversationConfig = ConversationConfig(
            dynamicVariables: conversationConfiguration.metadata,
            userId: conversationConfiguration.userId
        )
        return conversationConfig
    }
}

/// ElevenLabs AI Agent Conversation Service
/// This service is exclusively for AI-powered agent interactions
/// For user-to-user conversations, use native audio recording and transcription services
final class ElevenLabsConversationalAI: BaseService, AIAgentConversationProtocol {
    @Published private var _connectionState: ConversationConnectionState = .disconnected
    @Published private var _isConnected = false
    @Published private var _isAgentTalking = false // New property to track agent talking state
    @Published private var _conversationMessages: [ConversationMessage] = [] // Track conversation messages
    @Published private var _agentAudioStream = PassthroughSubject<AVAudioPCMBuffer, Never>() // Agent audio stream
    @Published private var _userAudioStream = PassthroughSubject<AVAudioPCMBuffer, Never>() // User audio stream
    
    var connectionState: AnyPublisher<ConversationConnectionState, Never> {
        $_connectionState.eraseToAnyPublisher()
    }
    
    var isConnected: AnyPublisher<Bool, Never> {
        $_isConnected.eraseToAnyPublisher()
    }
    
    // New publisher for agent talking state
    var isAgentTalking: AnyPublisher<Bool, Never> {
        $_isAgentTalking.eraseToAnyPublisher()
    }
    
    // New publisher for conversation messages
    var conversationMessages: AnyPublisher<[ConversationMessage], Never> {
        $_conversationMessages.eraseToAnyPublisher()
    }
    
    // New publisher for agent audio stream
    var agentAudioStream: AnyPublisher<AVAudioPCMBuffer, Never> {
        _agentAudioStream.eraseToAnyPublisher()
    }
    
    // New publisher for user audio stream
    var userAudioStream: AnyPublisher<AVAudioPCMBuffer, Never> {
        _userAudioStream.eraseToAnyPublisher()
    }
    
    private let networkService: any NetworkServiceProtocol
    private var configuration: ConversationConfiguration?
    private var cancellables = Set<AnyCancellable>()
    private var conversation: Conversation?
    
    init(networkService: any NetworkServiceProtocol) {
        self.networkService = networkService
        super.init()
    }
    
    func startConversation(
        with configuration: ConversationConfiguration
    ) async throws {
        guard _connectionState == .disconnected else {
            throw SpeechError.invalidConfiguration("Conversation already active")
        }
        
        self.configuration = configuration
        _connectionState = .connecting
        setLoading(true)
        
        do {
            // Create SDK-specific configuration
            let config = ConversationConfigAdapter.convert(configuration)
            
            // Start conversation using the SDK adapter
            conversation = try await startSDKConversation(
                agentId: configuration.agentId,
                config: config
            )
            
            // Enable automatic audio streaming before the conversation starts
//            await conversation?.enableAutoAudioStreaming()

            // Send initial message if provided
            if let initialMessage = configuration.initialMessage {
                try await conversation?.sendMessage(initialMessage)
            }
            
            // Setup observers
            await setupObservers()
            
            _connectionState = .connected
            _isConnected = true
            setLoading(false)
            
            _connectionState = .active
            
        } catch {
            _connectionState = .error(error)
            _isConnected = false
            setLoading(false)
            throw error
        }
    }
    
    func sendMessage(_ message: String) async throws {
        guard _isConnected else {
            throw SpeechError.invalidConfiguration("Not connected")
        }
        
        guard let conversation = conversation else {
            throw SpeechError.serviceUnavailable
        }
                
        // ElevenLabsSDK uses sendUserMessage
        try await conversation.sendMessage(message)
    }
    
    func pauseConversation() {
        // Note: ElevenLabsSDK may not have a pause/mute method
        // Update this based on available SDK methods
        _connectionState = .paused
    }
    
    func resumeConversation() {
        // Note: ElevenLabsSDK may not have a resume/unmute method
        // Update this based on available SDK methods
        if _isConnected {
            _connectionState = .active
        }
    }
    
    func endConversation() {
        // ElevenLabs uses endSession
        Task { @MainActor in
            // Audio streaming stops automatically when conversation ends
            await conversation?.endConversation()

            // Clean up
            cancellables.removeAll()
            conversation = nil
            _connectionState = .disconnected
            _isConnected = false
            _isAgentTalking = false // Reset agent talking state
            configuration = nil
        }
    }
    
    // MARK: - Private Methods
    
    @MainActor
    private func setupObservers() {
        guard let conversation = conversation else {
            print("Conversation does not exist for observers")
            return
        }
        
        // Observe conversation connection state
        conversation.$state
            .receive(on: RunLoop.main)
            .sink { [weak self] state in
                guard let self = self else { return }
                
                print("Connection state changed: \(state)")
                print("Was agent state changed: \(conversation.agentState)")
                
                // Map SDK state to our ConversationConnectionState
                switch state {
                case .idle:
                    self._connectionState = .disconnected
                case .connecting:
                    self._connectionState = .connecting
                case .active:
                    self._connectionState = .active
                    self._isConnected = true
                case .ended:
                    self._connectionState = .disconnected
                    self._isConnected = false
                case .error(let error):
                    self._connectionState = .error(error)
                    self._isConnected = false
                @unknown default:
                    self._connectionState = .disconnected
                    self._isConnected = false
                }
            }
            .store(in: &cancellables)
        
        // Observe agent state
        conversation.$agentState
            .receive(on: RunLoop.main)
            .sink { [weak self] agentState in
                guard let self = self else { return }
                
                print("Agent state changed: \(agentState)")
                
                // Map agent state to talking state based on actual ElevenLabs SDK states
                switch agentState {
                case .speaking:
                    // Agent is actively speaking/responding
                    self._isAgentTalking = true
                    print("🤖 Agent is speaking")
                    
                case .thinking:
                    // Agent is processing/thinking (could be considered "talking" for UI purposes)
                    self._isAgentTalking = true
                    print("🧠 Agent is thinking/processing")
                    
                case .listening:
                    // Agent is listening for user input
                    self._isAgentTalking = false
                    print("👂 Agent is listening")
                    
                case .initializing:
                    // Agent is initializing - not talking yet
                    self._isAgentTalking = false
                    print("⚙️ Agent is initializing")
                    
//                case .connecting:
//                    // Agent is connecting - not talking yet
//                    self._isAgentTalking = false
//                    print("🔗 Agent is connecting")
                    
//                case .disconnected:
//                    // Agent is disconnected - not talking
//                    self._isAgentTalking = false
//                    print("❌ Agent is disconnected")
                    
//                case .unknown:
//                    // Unknown state - handle conservatively
//                    self._isAgentTalking = false
//                    print("❓ Agent state is unknown")
                    
                @unknown default:
                    // Handle any future states conservatively
                    self._isAgentTalking = false
                    print("❓ Unknown agent state: \(agentState)")
                }
            }
            .store(in: &cancellables)

        // Observe conversation messages if needed
        conversation.$messages
            .receive(on: DispatchQueue.main)
            .sink { [weak self] messages in
                guard let self = self else { return }

                // Process messages if needed for the conversation flow
                print("Received \(messages.count) messages in conversation")
                
                // Convert SDK messages to our internal format
                let conversationMessages = messages.map { sdkMessage in
                    // Log each message for debugging
                    let sender = sdkMessage.role == .user ? "👤 User" : "🤖 Agent"
                    print("\(sender): \(sdkMessage.content)")
                    print("Message: \(sdkMessage)")
                    
                    return ConversationMessage(
                        id: UUID().uuidString,
                        content: sdkMessage.content,
                        sender: sdkMessage.role == .user ? .user : .agent,
                        timestamp: Date(), // SDK might not provide timestamp, use current time
                        messageType: .text, // Default to text, could be enhanced for audio
                        metadata: [
                            "role": sdkMessage.role == .user ? "user" : "agent",
                            "messageId": sdkMessage.id ?? UUID().uuidString
                        ]
                    )
                }
                
                // Update our internal message store

            }
            .store(in: &cancellables)

        // Audio streaming will start automatically due to enableAutoAudioStreaming()
        // Subscribe to user audio frames
        // TODO: - Uncomment when this functionality is available.
//        conversation.$userAudioFrame
//            .compactMap { $0 }
//            .receive(on: DispatchQueue.global(qos: .userInitiated))
//            .sink { [weak self] frame in
//                self?.handleUserAudio(frame)
//            }
//            .store(in: &cancellables)

        // Subscribe to agent audio frames
        // TODO: - Uncomment when this functionality is available.
//        conversation.$agentAudioFrame
//            .compactMap { $0 }
//            .receive(on: DispatchQueue.main)
//            .sink { [weak self] frame in
//                self?.handleAgentAudio(frame)
//            }
//            .store(in: &cancellables)
        
        // Optional: Subscribe to latest frame from either source
        // TODO: - Uncomment when this functionality is available.
//        conversation.$latestAudioFrame
//            .compactMap { $0 }
//            .sink { frame in
//                print("Audio frame from \(frame.source.rawValue): \(frame.duration)s")
//            }
//            .store(in: &cancellables)
    }
    
    // MARK: - Audio Handling Methods
    // TODO: - Uncomment when this functionality is available.
//    private func handleUserAudio(_ frame: AudioFrameData) {
//        do {
//            // Convert to standard transcription format (16kHz mono)
//            let convertedAudioData = try frame.convert(to: .transcriptionFormat)
//            
////            print("🎙️ User audio frame: \(frame.duration)s, converted to \(convertedAudioData.count) bytes")
//            
//            // Convert Data to AVAudioPCMBuffer for our audio stream
//            if let audioBuffer = convertAudioDataToBuffer(convertedAudioData) {
//                _userAudioStream.send(audioBuffer)
//            }
//            
//        } catch {
//            print("❌ User audio conversion failed: \(error)")
//        }
//    }
    
    // TODO: - Uncomment when this functionality is available.
//    private func handleAgentAudio(_ frame: AudioFrameData) {
//        do {
//            // Convert to standard transcription format
//            let convertedAudioData = try frame.convert(to: .transcriptionFormat)
//            
////            print("🎤 Agent audio frame: \(frame.duration)s, converted to \(convertedAudioData.count) bytes")
//            
//            // Convert Data to AVAudioPCMBuffer for our audio stream
//            if let audioBuffer = convertAudioDataToBuffer(convertedAudioData) {
//                _agentAudioStream.send(audioBuffer)
//            }
//            
//        } catch {
//            print("❌ Agent audio conversion failed: \(error)")
//        }
//    }
    
    // MARK: - Audio Conversion Helper
    
    private func convertAudioDataToBuffer(_ audioData: Data) -> AVAudioPCMBuffer? {
        // Create AVAudioFormat for transcription (16kHz mono)
        guard let avFormat = AVAudioFormat(
            commonFormat: .pcmFormatFloat32,
            sampleRate: 16000, // Transcription format is 16kHz
            channels: 1, // Mono
            interleaved: false
        ) else {
            print("❌ Failed to create AVAudioFormat")
            return nil
        }
        
        // Calculate frame capacity based on the audio data
        // Assuming float32 format, each sample is 4 bytes
        let frameCapacity = AVAudioFrameCount(audioData.count / 4)
        
        // Create the buffer
        guard let buffer = AVAudioPCMBuffer(pcmFormat: avFormat, frameCapacity: frameCapacity) else {
            print("❌ Failed to create AVAudioPCMBuffer")
            return nil
        }
        
        // Set the actual frame length
        buffer.frameLength = frameCapacity
        
        // Copy audio data to buffer
        // Since we're working with mono audio, we have a single channel
        if let channelData = buffer.floatChannelData?[0] {
            audioData.withUnsafeBytes { bytes in
                // Assuming the data is already in float32 format
                if let floatBytes = bytes.bindMemory(to: Float.self).baseAddress {
                    memcpy(channelData, floatBytes, audioData.count)
                }
            }
        }
        
        return buffer
    }
}
