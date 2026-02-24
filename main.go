package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strings"
	"sync"

	"github.com/nbd-wtf/go-nostr"
	"github.com/nbd-wtf/go-nostr/nip19"
)

func isLocalRelay(relay string) bool {
	u, err := url.Parse(relay)
	if err != nil {
		return false
	}
	host := u.Hostname()
	if host == "localhost" || host == "127.0.0.1" || host == "::1" {
		return true
	}
	suffix := strings.TrimPrefix(host, "www.")
	return strings.HasSuffix(suffix, ".localhost") ||
		strings.HasSuffix(suffix, ".onion") ||
		strings.HasPrefix(host, "192.168.") ||
		strings.HasPrefix(host, "10.") ||
		strings.HasPrefix(host, "172.16.")
}

func fetchRelays() ([]string, error) {
	resp, err := http.Get("https://raw.githubusercontent.com/sesseor/nostr-relays-list/main/relays.txt")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var relays []string
	for _, line := range strings.Split(string(body), "\n") {
		relay := strings.TrimSpace(line)
		if relay != "" && strings.HasPrefix(relay, "wss://") && !isLocalRelay(relay) {
			relays = append(relays, relay)
		}
	}

	return relays, nil
}

func normalizeID(id string) string {
	prefix, value, err := nip19.Decode(id)
	if err != nil {
		if len(id) == 64 && isHex(id) {
			return id
		}
		return ""
	}
	switch prefix {
	case "nevent", "note":
		if ep, ok := value.(nostr.EventPointer); ok {
			return ep.ID
		}
		if e, ok := value.(string); ok {
			return e
		}
	case "naddr":
		if m, ok := value.(map[string]any); ok {
			if id, ok := m["id"].(string); ok {
				return id
			}
		}
	}
	return ""
}

func isHex(s string) bool {
	for _, c := range s {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func normalizeKey(nsec string) string {
	prefix, value, err := nip19.Decode(nsec)
	if err != nil {
		return nsec
	}
	if prefix == "nsec" {
		if e, ok := value.(string); ok {
			return e
		}
	}
	return nsec
}

func fetchRelaysFromFile(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var relays []string
	for _, line := range strings.Split(string(data), "\n") {
		relay := strings.TrimSpace(line)
		if relay != "" && strings.HasPrefix(relay, "wss://") && !isLocalRelay(relay) {
			relays = append(relays, relay)
		}
	}
	return relays, nil
}

func publishToRelay(ctx context.Context, relayCh <-chan string, event nostr.Event, wg *sync.WaitGroup) {
	defer wg.Done()
	for url := range relayCh {
		relay, err := nostr.RelayConnect(ctx, url)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error connecting to %s: %v\n", url, err)
			continue
		}
		err = relay.Publish(ctx, event)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error publishing to %s: %v\n", url, err)
		}
		relay.Close()
	}
}

func main() {
	var showRelays bool
	var relayFile string
	var workers int
	flag.BoolVar(&showRelays, "l", false, "show relay list")
	flag.StringVar(&relayFile, "r", "", "relay list file")
	flag.IntVar(&workers, "w", runtime.GOMAXPROCS(0), "number of workers")
	flag.Parse()

	eventIDs := flag.Args()

	var relays []string
	var err error
	if relayFile != "" {
		relays, err = fetchRelaysFromFile(relayFile)
	} else {
		relays, err = fetchRelays()
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: failed to fetch relays: %v\n", err)
		os.Exit(1)
	}

	if showRelays {
		for _, r := range relays {
			fmt.Println(r)
		}
		return
	}

	if len(eventIDs) == 0 {
		fmt.Fprintf(os.Stderr, "Usage: %s [event-id...]\n", os.Args[0])
		os.Exit(1)
	}

	nsec := normalizeKey(os.Getenv("NOSTR_NSEC"))
	if nsec == "" {
		fmt.Fprintf(os.Stderr, "Error: NOSTR_NSEC environment variable is required\n")
		os.Exit(1)
	}

	ctx := context.Background()

	event := nostr.Event{
		Kind:      5,
		Content:   "",
		Tags:      nostr.Tags{},
		CreatedAt: nostr.Now(),
	}

	for _, id := range eventIDs {
		normalized := normalizeID(id)
		if normalized != "" {
			event.Tags = append(event.Tags, nostr.Tag{"e", normalized})
		}
	}

	if len(event.Tags) == 0 {
		fmt.Fprintf(os.Stderr, "Error: no valid event IDs provided\n")
		os.Exit(1)
	}

	err = event.Sign(nsec)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: failed to sign event: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Publishing deletion event: %s\n", event.ID)

	relayCh := make(chan string)

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go publishToRelay(ctx, relayCh, event, &wg)
	}

	for _, r := range relays {
		relayCh <- r
	}
	close(relayCh)
	wg.Wait()

	fmt.Println("Done")
}
