package util

import (
	"bufio"
	"os"
	"sync"

	"github.com/sirupsen/logrus"
)

func LoadDone(fileName string) map[string]bool {
	done := make(map[string]bool)
	lines, err := ReadLinesFromFile(fileName)
	if err != nil {
		logrus.Fatal(err)
	}

	for _, line := range lines {
		done[line] = true
	}

	return done
}

var openedFiles = map[string]*os.File{}
var mutex = &sync.Mutex{}

func WriteLineToLog(filename string, s string) {
	f, ok := openedFiles[filename]
	if !ok {
		var err error
		f, err = os.OpenFile(filename, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
		if err != nil {
			logrus.Fatalf("error opening file: %v", err)
		}
		mutex.Lock()
		openedFiles[filename] = f
		mutex.Unlock()
	}

	if _, err := f.WriteString(s + "\n"); err != nil {
		logrus.Fatalf("error writing to file: %v", err)
	}
}

func ReadLinesFromFile(filename string) ([]string, error) {
	// Check if the file exists
	_, err := os.Stat(filename)
	if os.IsNotExist(err) {
		return []string{}, nil
	}

	// Open the file
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	// Read the file line by line
	scanner := bufio.NewScanner(file)
	var lines []string
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}

	return lines, nil
}
