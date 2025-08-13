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
	"slices"
	"sync"

	"github.com/bluesky-social/indigo/api/bsky"
	"github.com/bluesky-social/indigo/xrpc"
	"github.com/stanfordio/skyfall/pkg/census"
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

	stlFile := prepareOutputFile()
	go hireWriter(stlFile, results, writerFlushed)

	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			hireWorker(w, jobs, results)
		}()
	}

	censusFile := prepareInputFile()
	hireScanner(censusFile, jobs)

	close(jobs)
	wg.Wait()
	close(results)
	<-writerFlushed
}

func prepareOutputFile() *os.File {
	stlFilepath := filepath.Join(".", "sacred-timeline.jsonl")

	if _, err := os.Stat(stlFilepath); err == nil {
		log.Fatalln("Output file exists at " + stlFilepath + " .")
	} else if !errors.Is(err, os.ErrNotExist) {
		check(err, "Error getting output file status, but not because it does not exist.")
	}

	stlFile, err := os.Create(stlFilepath)
	check(err, "Error creating output file.")

	return stlFile
}

func hireWriter(stlFile *os.File, results <-chan string, writerFlushed chan<- bool) {
	log.Println("writer hired")

	defer stlFile.Close()

	stlWriter := bufio.NewWriter(stlFile)

	for r := range results {
		_, err := fmt.Fprintln(stlWriter, r)
		check(err, "Error buffered-writing result.")
	}

	err := stlWriter.Flush()
	check(err, "Error flushing the write buffer to output.")

	log.Println("writer flushed")
	writerFlushed <- true
}

func hireWorker(id int, jobs <-chan string, results chan<- string) {
	log.Println("worker", id, "hired")

	wg := sync.WaitGroup{}
	ctx := context.Background()
	c := &xrpc.Client{Host: "https://public.api.bsky.app"}

	for j := range jobs {
		log.Println("worker", id, "got job", j)

		actor := j
		cursors := make([]string, 1)
		for {
			cursor := cursors[len(cursors)-1]

			log.Println("worker", id, "working on job", j, "w cursor", cursor)

			output, err := bsky.FeedGetAuthorFeed(ctx, c, actor, cursor, "", true, 100)
			if err != nil {
				check(err, "Error getting author feed.", "actor: "+actor, "cursor: "+cursor)
				break
			}

			wg.Add(1)
			go func() {
				defer wg.Done()
				hirePreWriteProcessor(output.Feed, results, actor, cursor)
			}()

			if output.Cursor == nil {
				break
			}

			nextCursor := *output.Cursor

			if slices.Contains(cursors, nextCursor) {
				log.Println("Error getting a cursor seen before.", "actor: "+actor, "cursor: "+cursor)
				break
			}
			cursors = append(cursors, nextCursor)
		}
		log.Println("worker", id, "finished job", j)
	}
	log.Println("worker", id, "waiting for pre-write processors")
	wg.Wait()
	log.Println("worker", id, "dismissed")
}

func hirePreWriteProcessor(outputFeed []*bsky.FeedDefs_FeedViewPost, results chan<- string, actor string, cursor string) {
	for _, feedViewPost := range outputFeed {
		if feedViewPost.Reason != nil {
			if feedViewPost.Reason.FeedDefs_ReasonRepost != nil {
				continue
			}
		}

		b, err := json.Marshal(feedViewPost.Post)
		check(err, "Error marshaling feedViewPost.Post.", "actor: "+actor, "cursor: "+cursor)

		results <- string(b)
	}
}

func prepareInputFile() *os.File {
	censusFilepath := filepath.Join(".", "census.jsonl")

	censusFile, err := os.Open(censusFilepath)
	check(err, "Error opening input file "+censusFilepath+" .")

	return censusFile
}

func hireScanner(censusFile *os.File, jobs chan<- string) {
	log.Println("scanner hired")

	defer censusFile.Close()

	censusScanner := bufio.NewScanner(censusFile)
	for censusScanner.Scan() {
		line := censusScanner.Text()
		censusEntry := census.CensusFileEntry{}

		err := json.Unmarshal([]byte(line), &censusEntry)
		check(err, "Error unmarshaling line.", "line:"+line)

		jobs <- censusEntry.Did
	}
	check(censusScanner.Err(), "Error buffered-scanning.")

	log.Println("scanner done")
}
