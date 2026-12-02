namespace UnifiedPlatform.Domain.Enums;

/// <summary>
/// 단일 소켓 연결 위에서 다중화되는 논리 채널 프리픽스(1바이트) 규격
/// </summary>
public enum FrameChannelType : byte
{
    ControlAndChat = 0x01,
    FastBinaryRelay = 0x02,
    WebRtcSignaling = 0x03,
    MessageQueueStream = 0x04
}

public enum DevicePlatform
{
    Unknown = 0,
    WindowsDesktop = 1,
    LinuxDesktop = 2,
    MacDesktop = 3,
    MobileWeb = 4,
    BackgroundWorker = 5
}
