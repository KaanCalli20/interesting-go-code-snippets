package thirdparty

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

type Client struct {
	BaseURL    string
	Username   string
	Password   string
	HttpClient *http.Client
}

func NewClient(config Config) (*Client, error) {
	return &Client{
		BaseURL:    config.BaseURL,
		Username:   config.Username,
		Password:   config.Password,
		HttpClient: &http.Client{},
	}, nil
}

func (client *Client) SubmitFile(ctx context.Context, externalReference string, caseNumber string, filename string, fileContent string) error {

	request := map[string]string{
		"externalReference": externalReference,
		"caseNumber":        caseNumber,
		"filename":          filename,
		"fileContent":       fileContent,
	}
	payload, err := json.Marshal(request)

	req, err := http.NewRequestWithContext(ctx, "POST", client.BaseURL+"/files", bytes.NewBuffer(payload))
	if err != nil {
		return err
	}

	req.Header.Set("Content-Type", "application/json")
	req.SetBasicAuth(client.Username, client.Password)

	resp, err := client.HttpClient.Do(req)
	if err != nil {
		return err
	}

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("failed to submit file: %s", string(bodyBytes))
	}

	return nil
}
