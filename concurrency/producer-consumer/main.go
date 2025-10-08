package main

import (
	"context"
	"encoding/base64"
	"encoding/csv"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"producer_consumer/storage_gateway"
	"producer_consumer/thirdparty"
	"producer_consumer/util"
)

const (
	DONE_FILE_PATH       = "concurrency/producer-consumer/files/done.txt"
	FILES_TO_PROCES_PATH = "concurrency/producer-consumer/files/files_to_process.csv"
)

type Config struct {
	StorageGatewayClient *storage_gateway.StorageGatewayClient
	ExternalAPIClient    *thirdparty.Client
}

type FileRecord struct {
	ExternalReference string
	CaseNumber        string
	FileName          string
	FileUrl           string
	FileContent       string
}

func main() {
	ctx := context.Background()

	baseURL := flag.String("url", "", "Base URL for External API")
	username := flag.String("username", "", "Username for External API")
	password := flag.String("password", "", "Password for External API")

	flag.Parse()

	apiConfig := thirdparty.Config{
		BaseURL:  *baseURL,
		Username: *username,
		Password: *password,
		Timeout:  30 * time.Second,
	}

	// make connection with the external api and storage gateway
	storageClient, err := storage_gateway.NewStorageGatewayClient("localhost:8080")
	if err != nil {
		logrus.Fatal("failed to create storage client:", err)
	}

	apiClient, err := thirdparty.NewClient(apiConfig)
	if err != nil {
		logrus.Fatal("failed to create API client:", err)
	}

	// read the csv file
	csvRecords, err := readCSV(FILES_TO_PROCES_PATH)
	if err != nil {
		logrus.Fatal("failed to read csv file:", err)
	}

	config := Config{
		StorageGatewayClient: storageClient,
		ExternalAPIClient:    apiClient,
	}

	fileChannel := make(chan FileRecord)
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		config.prepareFiles(ctx, csvRecords, fileChannel)
	}()

	go func() {
		defer wg.Done()
		err := config.uploadFiles(ctx, fileChannel)
		if err != nil {
			logrus.Error("failed to upload files:", err)
		}
	}()

	wg.Wait()
}

func (c Config) prepareFiles(ctx context.Context, csvRecords []FileRecord, fileChannel chan FileRecord) {
	defer close(fileChannel)

	// read the completed.txt file and populate the completed map
	completedMap := util.LoadDone(DONE_FILE_PATH)
	nProcessed := 0

	// iterate through the csv file and process the files
	for _, record := range csvRecords {
		select {
		case <-ctx.Done():
			logrus.Error("context cancelled in prepareFiles:", ctx.Err())
			return
		default:
		}

		if _, ok := completedMap[record.CaseNumber]; ok {
			nProcessed++
			continue
		}

		fileUrl, err := c.StorageGatewayClient.CreatePresignedUrl(ctx, record.FileUrl)
		if err != nil {
			logrus.Error("failed to create presigned url:", err)
			continue
		}

		fileContent, err := DownloadFile(fileUrl)
		if err != nil {
			logrus.Error("failed to download file:", err)
			continue
		}

		record.FileContent = fileContent
		fileChannel <- record
		nProcessed++
	}
	fmt.Printf("Total prepared files: %d \n", nProcessed)
}

func (c Config) uploadFiles(ctx context.Context, fileChannel chan FileRecord) error {
	nUploaded := 0
	defer func() {
		fmt.Printf("Total uploaded files: %d \n", nUploaded)
	}()

	for {
		select {
		case record, ok := <-fileChannel:
			if !ok {
				return nil // Channel closed, defer will print the count
			}

			err := c.ExternalAPIClient.SubmitFile(ctx, record.ExternalReference, record.CaseNumber, record.FileName, record.FileContent)
			if err != nil {
				logrus.Error("failed to submit files to external service:", err)
			} else {
				nUploaded++
				util.WriteLineToLog(DONE_FILE_PATH, record.CaseNumber)
				fmt.Println("Successfully submitted file:", record.CaseNumber)
			}

		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func readCSV(filename string) ([]FileRecord, error) {
	f, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	csvReader := csv.NewReader(f)
	csvReader.Comma = ';'
	// skip the header
	_, err = csvReader.Read()
	if err != nil {
		return nil, err
	}

	content := make([]FileRecord, 0)
	for {
		record, err := csvReader.Read()
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}

		// process the record
		fileRecord := FileRecord{
			ExternalReference: record[0],
			CaseNumber:        record[1],
			FileName:          record[5],
			FileUrl:           record[6],
			FileContent:       "",
		}

		content = append(content, fileRecord)
		fmt.Printf("Processing - Reference: %s, File: %s, Date: %s\n",
			record[0], record[1], record[2])
	}

	return content, nil
}

func DownloadFile(url string) (string, error) {
	if url == "" {
		return "", nil
	}

	resp, err := http.Get(url) //nolint:gosec
	if err != nil {
		return "", err
	}

	defer func(Body io.ReadCloser) {
		if err := Body.Close(); err != nil {
			logrus.WithError(err).Error("failed to close response body")
		}
	}(resp.Body)

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("failed to download file from %s: %s", url, resp.Status)
	}

	buffer, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}

	base64String := base64.StdEncoding.EncodeToString(buffer)
	return base64String, nil
}

// utility function to save downloaded files for testing
func saveToFile(filename, data string) error {
	decoded, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		return fmt.Errorf("failed to decode base64 string: %w", err)
	}

	err = os.WriteFile("concurrency/producer-consumer/downloaded-files/"+filename, decoded, 0644)
	if err != nil {
		return fmt.Errorf("failed to write file: %w", err)
	}
	return nil
}
