package protocol

type HTTPRequestPayload struct {
	RequestID string              `json:"requestId"`
	Method    string              `json:"method"`
	URL       string              `json:"url"`
	Headers   map[string][]string `json:"headers"`
	Body      []byte              `json:"body"`
}

type HTTPResponsePayload struct {
	RequestID  string              `json:"requestId"`
	StatusCode int                 `json:"statusCode"`
	Headers    map[string][]string `json:"headers"`
	Body       []byte              `json:"body"`
	Error      string              `json:"error,omitempty"`
}

type TunnelOpenPayload struct {
	TunnelID string `json:"tunnelId"`
	Address  string `json:"address"`
}

type TunnelOpenedPayload struct {
	TunnelID string `json:"tunnelId"`
	Error    string `json:"error,omitempty"`
}

type TunnelDataPayload struct {
	TunnelID string `json:"tunnelId"`
	Data     []byte `json:"data"`
}

type TunnelClosePayload struct {
	TunnelID string `json:"tunnelId"`
}
