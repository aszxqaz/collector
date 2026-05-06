package rtds

type event struct {
	Type string `json:"type"`
}

type subscribeEvent struct {
	Payload subscribeEventPayload `json:"payload"`
}

type subscribeEventPayload struct {
	Data []dataPoint `json:"data"`
}

type dataPoint struct {
	Timestamp int64   `json:"timestamp"`
	Value     float64 `json:"value"`
}

type updateEvent struct {
	Payload dataPoint `json:"payload"`
}
