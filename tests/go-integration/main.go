package main

import (
	"context"
	"fmt"
	"os"
	"time"

	yuumi "github.com/YuumiConnectionLibrary/yuumi"
)

func main() {
	client, err := yuumi.NewClient(yuumi.Config{
		EndpointName: os.Getenv("YUUMI_ENDPOINT_NAME"),
		Token:        yuumi.Token(os.Getenv("YUUMI_TOKEN")),
		Listen: yuumi.ListenOptions{
			Heartbeat: yuumi.HeartbeatOptions{Disabled: true},
		},
	})
	if err != nil {
		fail(err)
	}
	if err := client.Open(); err != nil {
		fail(err)
	}
	defer client.Close()
	fmt.Println("READY")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := client.WaitConnected(ctx); err != nil {
		fail(err)
	}
	response, channel, err := client.Request(
		ctx,
		map[string]any{"from": "go", "opaque": []any{1, "two", true}},
		yuumi.ChannelCommand,
	)
	if err != nil {
		fail(err)
	}
	payload, ok := response.(map[string]any)
	if !ok || payload["from"] != "typescript" || channel != yuumi.ChannelData {
		fail(fmt.Errorf("unexpected response channel=%d payload=%#v", channel, response))
	}
	fmt.Println("PASS")
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

/*
The helper is an integration-only executable. It exercises the public Go
listener and TypeScript engine without adding process lifecycle policy to
either SDK.
*/
