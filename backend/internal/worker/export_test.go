package worker

// Expose the delivery boundary only to integration tests so they can interrupt
// the real consumer between a broker Confirm and the original ACK.
var RunFollowingFanoutWithQuarantineForTest = runFollowingFanoutConsumer

var WriteV1FollowingCandidatesForTest = writeFollowingCandidates

// RunKafkaLikesOnForTest exposes the production like loop with an isolated
// topic/group and an optional post-commit observer for fault injection.
var RunKafkaLikesOnForTest = runKafkaLikes
