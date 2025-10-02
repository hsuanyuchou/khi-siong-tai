package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"

	"github.com/bluesky-social/indigo/api/bsky"
	"github.com/bluesky-social/indigo/xrpc"
)

func check(e error, msgs ...string) {
	if e != nil {
		for _, msg := range msgs {
			log.Println(msg)
		}
		log.Println(e)
	}
}

func main() {
	const numWorkers = 65
	const numJobs = 999_999
	const numResults = 999_999

	wg := sync.WaitGroup{}
	writerFlushed := make(chan bool, 1)
	jobs := make(chan string, numJobs)
	results := make(chan string, numResults)

	outputFile := prepareOutputFile()
	go hireWriter(outputFile, results, writerFlushed)

	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			hireWorker(w, jobs, results)
		}()
	}

	inputFile := prepareInputFile()
	hireScanner(inputFile, jobs)

	close(jobs)
	wg.Wait()
	close(results)
	<-writerFlushed
}

func prepareOutputFile() *os.File {
	outputFilepath := filepath.Join(".", "postViews.jsonl")

	if _, err := os.Stat(outputFilepath); err == nil {
		log.Fatalln("Output file exists at " + outputFilepath + " .")
	} else if !errors.Is(err, os.ErrNotExist) {
		check(err, "Error getting output file status, but not because it does not exist.")
	}

	outputFile, err := os.Create(outputFilepath)
	check(err, "Error creating output file.")

	return outputFile
}

func hireWriter(outputFile *os.File, results <-chan string, writerFlushed chan<- bool) {
	log.Println("writer hired")

	defer outputFile.Close()

	outputWriter := bufio.NewWriter(outputFile)

	for r := range results {
		_, err := fmt.Fprintln(outputWriter, r)
		check(err, "Error buffered-writing result.")
	}

	err := outputWriter.Flush()
	check(err, "Error flushing the write buffer to output.")

	log.Println("writer flushed")
	writerFlushed <- true
}

func hireWorker(id int, jobs <-chan string, results chan<- string) {
	log.Println("worker", id, "hired")

	wg := sync.WaitGroup{}
	ctx := context.Background()
	c := &xrpc.Client{Host: "https://public.api.bsky.app"}

	for uri := range jobs {
		log.Println("worker", id, "got job", uri)

		output, err := bsky.FeedGetPosts(ctx, c, []string{uri})
		if err != nil {
			check(err, "Error getting posts.", "uri: "+uri)
			break
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			hirePreWriteProcessor(output.Posts, results, uri)
		}()

		log.Println("worker", id, "finished job", uri)
	}
	log.Println("worker", id, "waiting for pre-write processors")
	wg.Wait()
	log.Println("worker", id, "dismissed")
}

func hirePreWriteProcessor(outputPosts []*bsky.FeedDefs_PostView, results chan<- string, uri string) {
	for _, post := range outputPosts {
		b, err := json.Marshal(post)
		check(err, "Error marshaling post.", "uri: "+uri)

		results <- string(b)
	}
}

func prepareInputFile() *os.File {
	inputFilepath := filepath.Join(".", "post-uris.jsonl")

	inputFile, err := os.Open(inputFilepath)
	check(err, "Error opening input file "+inputFilepath+" .")

	return inputFile
}

func hireScanner(inputFile *os.File, jobs chan<- string) {
	log.Println("scanner hired")

	defer inputFile.Close()

	inputScanner := bufio.NewScanner(inputFile)
	for inputScanner.Scan() {
		line := inputScanner.Text()
		uri := ""

		err := json.Unmarshal([]byte(line), &uri)
		check(err, "Error unmarshaling line.", "line:"+line)

		jobs <- uri
	}
	check(inputScanner.Err(), "Error buffered-scanning.")

	log.Println("scanner done")
}
