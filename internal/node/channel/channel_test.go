package channel_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
)

func TestAdapterHandleWebhookPreservesBinaryGzipBody(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	zips := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")

	data, err := plugin.PackArchive(map[string][]byte{
		"plugin.json": []byte(`{
			"id": "mock-binary-webhook",
			"name": "Binary Webhook Channel",
			"kind": "channel",
			"version": "0.4.0",
			"apiVersion": 1,
			"minHostVersion": "0.4.0",
			"main": "index.lua",
			"capabilities": ["webhook"],
			"permissions": { "webhook": true }
		}`),
		"index.lua": []byte(`
			local compress = require("bazaar.compress")
			local M = {}
			function M.connect() end
			function M.send() return { status = "sent" } end
			function M.disconnect() end
			function M.handleWebhook(req)
				local plain = compress.gzipDecompress(req.body)
				return { status = 200, body = plain }
			end
			return M
		`),
	})
	if err != nil {
		t.Fatal(err)
	}
	zipPath := filepath.Join(zips, "wh.zip")
	if err := os.WriteFile(zipPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	insp, err := store.InspectArchive(ctx, zipPath, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: zipPath,
		Source:      "local:" + zipPath,
		ApproveHash: insp.ApprovalHash,
	}); err != nil {
		t.Fatal(err)
	}
	inst, err := plugin.StartInstance(ctx, store, "mock-binary-webhook", plugin.InstanceConfig{
		InstanceID: "wh-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer inst.Stop()

	ad, err := channel.NewAdapter("wh-1", inst, nil)
	if err != nil {
		t.Fatal(err)
	}

	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	const wantPlain = "hello binary webhook payload \x00 with raw bytes"
	if _, err := gw.Write([]byte(wantPlain)); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}

	resp, err := ad.HandleWebhook(ctx, host.WebhookRequest{
		Method:  "POST",
		Path:    "/webhook",
		Headers: map[string]string{"content-encoding": "gzip"},
		Body:    gzBuf.String(),
	})
	if err != nil {
		t.Fatalf("HandleWebhook failed: %v", err)
	}
	if resp.Status != 200 || resp.Body != wantPlain {
		t.Fatalf("HandleWebhook corrupted binary gzip body: status=%d got=%q want=%q", resp.Status, resp.Body, wantPlain)
	}
}
