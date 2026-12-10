package kafka

// PublishPartitionForExperiment 沿用正式的发送确认与缓冲配置，测试可自行指定 Topic 和分区。
var PublishPartitionForExperiment = (*Producer).publish
