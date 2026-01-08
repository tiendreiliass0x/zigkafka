pub const ZigKafkaError = error{
    // Topic errors
    TopicNotFound,
    TopicAlreadyExists,
    InvalidTopicName,
    
    // Partition errors
    PartitionNotFound,
    PartitionAlreadyExists,
    InvalidPartitionId,
    PartitionNotAvailable,
    
    // Message errors
    MessageTooLarge,
    InvalidMessage,
    OffsetOutOfRange,
    
    // Producer errors
    ProducerClosed,
    ProducerTimeout,
    
    // Consumer errors
    ConsumerClosed,
    ConsumerTimeout,
    InvalidGroupId,
    
    // Network errors
    ConnectionFailed,
    RequestTimeout,
    InvalidRequest,
    
    // Storage errors
    DiskFull,
    CorruptedLog,
    FileNotFound,
    
    // Broker errors
    BrokerNotAvailable,
    InvalidBrokerId,
    
    // Generic errors
    OutOfMemory,
    InvalidConfiguration,
    InternalError,
};