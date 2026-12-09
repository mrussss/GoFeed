package kafka

// PublishPartitionForExperiment keeps production acknowledgments and buffering
// while letting the isolated test choose a topic and partition key.
var PublishPartitionForExperiment = (*Producer).publish
