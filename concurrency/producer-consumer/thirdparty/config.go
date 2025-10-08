package thirdparty

import (
	"net/http"
	"time"
)

type Config struct {
	BaseURL    string
	Username   string
	Password   string
	Timeout    time.Duration
	HttpClient *http.Client
}
