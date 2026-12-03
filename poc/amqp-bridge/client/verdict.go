package main

// ExpectedDeviations maps a scenario ID to the bridge deviation (DEV-nnn) that
// explains why the bridge's Outcome legitimately differs from RabbitMQ's.
//
// It starts empty on purpose. Add an entry only after a real run shows a
// difference, and only when the bridge's own deviation register (the
// "Every entry in full" section of the bridge docs) has an active entry that
// describes exactly that difference. Each entry carries a comment quoting the
// register line that justifies it, for example:
//
//	// DEV-001 "Transient things survive a broker restart" (register, Kind: invisible or safer)
//	"publish.persistent": "DEV-001",
//
// Never add an entry to silence a difference the register does not describe:
// that is a MISMATCH and must stay one.
var ExpectedDeviations = map[string]string{
	// DEV-005 "Queue length limits are approximate" (register, Kind: degraded):
	// "Every other limit, by count or with drop-head, is applied from the
	// bridge's periodic statistics sample, so a queue can overshoot by what
	// arrives within one collect_statistics_interval". Seen on GKE: the third
	// publish to an x-max-length 2 reject-publish queue was acked and stored.
	"maxlen.reject-publish": "DEV-005",
}

// Verdict compares the RabbitMQ and bridge outcomes of one scenario. Outcomes
// are equal when both OK and Detail are equal, so two identical failures
// (same normalised error) still match. When they differ, dev (the scenario's
// ExpectedDeviations entry, or "") decides between an expected deviation and
// a MISMATCH.
func Verdict(rabbit, bridge Outcome, dev string) string {
	if rabbit == bridge {
		return "match"
	}
	if dev != "" {
		return "expected deviation " + dev
	}
	return "MISMATCH"
}
