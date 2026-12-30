package client_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/roohi147/raftkv/pkg/client"
)

func ExampleNew() {
	cl, err := client.New(client.Options{
		Addrs:      []string{"127.0.0.1:8001", "127.0.0.1:8002", "127.0.0.1:8003"},
		RPCTimeout: 3 * time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if cerr := cl.Close(); cerr != nil {
			log.Printf("close client: %v", cerr)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, perr := cl.Put(ctx, "acct:100", []byte("active")); perr != nil {
		fmt.Println("put error:", perr)
		return
	}
	val, found, gerr := cl.Get(ctx, "acct:100")
	if gerr == nil && found {
		fmt.Println(string(val))
	}
}

func ExampleClient_ScanPrefix() {
	cl, err := client.New(client.Options{Addrs: []string{"127.0.0.1:8001"}})
	if err != nil {
		return
	}
	defer func() {
		if cerr := cl.Close(); cerr != nil {
			log.Printf("close client: %v", cerr)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var cursor string
	for {
		page, serr := cl.ScanPrefix(ctx, "acct:", client.ScanOptions{
			Limit:              100,
			Cursor:             cursor,
			ConsistentSnapshot: true,
		})
		if serr != nil {
			return
		}
		for _, item := range page.Items {
			fmt.Printf("%s=%s\n", item.Key, item.Value)
		}
		if !page.HasMore {
			break
		}
		cursor = page.NextCursor
	}
}

func ExampleClient_BeginTxn() {
	cl, err := client.New(client.Options{Addrs: []string{"127.0.0.1:8001"}})
	if err != nil {
		return
	}
	defer func() {
		if cerr := cl.Close(); cerr != nil {
			log.Printf("close client: %v", cerr)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	res, terr := cl.BeginTxn().
		IfValue("acct:checking", []byte("100")).
		IfExists("acct:savings").
		Put("acct:checking", []byte("75")).
		Put("acct:savings", []byte("225")).
		Commit(ctx)
	if terr != nil {
		return
	}
	fmt.Printf("committed=%v applied_ops=%d\n", res.Succeeded, res.AppliedOps)
}
