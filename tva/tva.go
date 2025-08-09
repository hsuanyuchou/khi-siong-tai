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
	"github.com/stanfordio/skyfall/pkg/census"
)

func main() {
	const numWorkers = 65
	const numJobs = 999_999
	const numResults = 999_999

	wg := sync.WaitGroup{}
	jobs := make(chan string, numJobs)
	results := make(chan *bsky.FeedGetAuthorFeed_Output, numResults)

	go func() {
		stlFilepath := filepath.Join(".", "sacred-timeline.jsonl")

		if _, err := os.Stat(stlFilepath); err == nil {
			log.Fatalln("Output file exists at", stlFilepath, ". Move it elsewhere before retry.")
		} else if !errors.Is(err, os.ErrNotExist) {
			check(err, "Error getting output file status, but not because it does not exist.")
		}

		stlFile, err := os.Create(stlFilepath)
		check(err, "Error creating output file.")
		defer stlFile.Close()

		stlWriter := bufio.NewWriter(stlFile)

		for output := range results {
			b, err := json.Marshal(output)
			check(err, "Error marshaling output.")

			_, err = fmt.Fprintln(stlWriter, string(b))
			check(err, "Error buffered-writing output.")
		}

		err = stlWriter.Flush()
		check(err, "Error flushing the write buffer to output.")
	}()

	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)

		go func() {
			defer wg.Done()
			hireWorker(w, jobs, results)
		}()
	}

	censusFilepath := filepath.Join(".", "census.jsonl")
	censusFile, err := os.Open(censusFilepath)
	check(err, "l53")
	defer censusFile.Close()

	censusScanner := bufio.NewScanner(censusFile)
	for censusScanner.Scan() {
		line := censusScanner.Text()
		censusEntry := census.CensusFileEntry{}

		err := json.Unmarshal([]byte(line), &censusEntry)
		check(err, "l64")

		jobs <- censusEntry.Did
	}
	check(censusScanner.Err(), "l68")
	close(jobs)

	wg.Wait()
	close(results)
}

func hireWorker(id int, jobs <-chan string, results chan<- *bsky.FeedGetAuthorFeed_Output) {
	log.Println("worker", id, "hired")

	ctx := context.Background()
	c := &xrpc.Client{Host: "https://public.api.bsky.app"}

	for j := range jobs {
		log.Println("worker", id, "got job", j)

		actor := j
		cursor := ""
		for {
			log.Println("worker", id, "working on job", j, "w cursor", cursor)

			output, err := bsky.FeedGetAuthorFeed(ctx, c, actor, cursor, "", true, 100)
			if err != nil {
				check(err, "Error getting author feed.", "actor: "+actor, "cursor: "+cursor)
				break
			}

			results <- output

			if output.Cursor == nil {
				break
			}
			cursor = *output.Cursor
		}

		log.Println("worker", id, "finished job", j)
	}

	log.Println("worker", id, "dismissed")
}

func check(e error, msgs ...string) {
	if e != nil {
		for _, msg := range msgs {
			log.Println(msg)
		}
		log.Println(e)
	}
}
