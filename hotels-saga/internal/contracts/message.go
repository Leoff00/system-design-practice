package contracts

type Command struct {
	SagaID      string `json:"sagaId"`
	Action      string `json:"action"`
	Destination string `json:"destination"`
	Detail      string `json:"detail"`
	FailAt      string `json:"failAt,omitempty"`
}

type Reply struct {
	SagaID  string `json:"sagaId"`
	Service string `json:"service"`
	Action  string `json:"action"`
	Success bool   `json:"success"`
	Error   string `json:"error,omitempty"`
}
