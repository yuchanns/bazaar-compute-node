// Package ghclient constructs shared go-github v93 clients and helpers for cmd/bcn.
package ghclient

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/google/go-github/v93/github"
)

// New builds a go-github client configured with User-Agent "bcn", $GITHUB_TOKEN
// when present, an optional custom http.Client, and an optional custom API base URL.
func New(api string, hc *http.Client) (*github.Client, error) {
	return NewWithToken(api, os.Getenv("GITHUB_TOKEN"), hc)
}

// NewWithToken builds a go-github client configured with User-Agent "bcn", an explicit
// auth token (empty means unauthenticated), an optional custom http.Client, and an optional API base URL.
func NewWithToken(api, token string, hc *http.Client) (*github.Client, error) {
	var opts []github.ClientOptionsFunc
	if hc != nil {
		// Copy the client value so auth transport wrapping never mutates the caller's client.
		copied := *hc
		opts = append(opts, github.WithHTTPClient(&copied))
	}
	opts = append(opts, github.WithUserAgent("bcn"))
	if token != "" {
		opts = append(opts, github.WithAuthToken(token))
	}
	if api != "" {
		base := strings.TrimRight(api, "/") + "/"
		opts = append(opts, github.WithURLs(&base, &base))
	}
	return github.NewClient(opts...)
}

// SplitRepo splits "owner/repo" into owner and repository name.
func SplitRepo(slug string) (string, string, error) {
	owner, repo, ok := strings.Cut(strings.TrimSpace(slug), "/")
	if !ok || owner == "" || repo == "" || strings.ContainsAny(owner+repo, "/ ") {
		return "", "", fmt.Errorf("invalid GitHub repository %q (want owner/repo)", slug)
	}
	return owner, repo, nil
}

// ListReleases fetches every page of releases for owner/repo.
func ListReleases(ctx context.Context, client *github.Client, owner, repo string) ([]*github.RepositoryRelease, error) {
	var all []*github.RepositoryRelease
	opts := &github.ListOptions{PerPage: 100, Page: 1}
	for {
		batch, resp, err := client.Repositories.ListReleases(ctx, owner, repo, opts)
		if err != nil {
			return nil, err
		}
		all = append(all, batch...)
		if resp == nil || resp.NextPage == 0 {
			break
		}
		opts.Page = resp.NextPage
	}
	return all, nil
}
