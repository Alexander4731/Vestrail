package llm

// CommitsOutput is the common replay boundary for provider and host failover.
// Message-start metadata alone is safe to discard when the attempt fails.
func (event StreamEvent) CommitsOutput() bool {
	switch event.Type {
	case SETextDelta, SEThinkingDelta, SEToolInputJSON:
		return event.Text != ""
	case SEToolUseStart, SEMessageDelta, SEMessageStop:
		return true
	default:
		return false
	}
}
