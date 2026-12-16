package payments

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"

	"github.com/code-payments/flipcash2-server/cdp"
)

// maxListPages bounds how many pages readAll follows. A page is 20 items
// unless Coinbase changes it, and a user has a handful of anything.
const maxListPages = 50

// listRequest is one of Coinbase's lists: the path it is read at, the filters
// that make it one customer's, and the name its pages give the items.
type listRequest struct {
	path  string
	query url.Values
	items string
}

// readPage reads the page of a list that its query asks for, and the token
// for the next.
//
// Coinbase may write an empty list as null, so null is no items. A page
// without the list is refused: it would otherwise read as a customer who has
// nothing.
func readPage[T any](ctx context.Context, c *Client, list listRequest) (items []T, nextPageToken string, err error) {
	want := "a page of " + list.items
	var page map[string]json.RawMessage
	if err := c.rest.Do(ctx, cdp.Request{
		Method:     http.MethodGet,
		Path:       list.path,
		Query:      list.query,
		WantStatus: http.StatusOK,
		Want:       want,
	}, &page); err != nil {
		return nil, "", err
	}
	if _, ok := page[list.items]; !ok {
		return nil, "", c.rest.MalformedResponse("page has no " + list.items)
	}
	// The decoder's message can quote the body; leave it out.
	if json.Unmarshal(page[list.items], &items) != nil {
		return nil, "", c.rest.MalformedResponse("body is not " + want)
	}
	if token, ok := page["nextPageToken"]; ok && json.Unmarshal(token, &nextPageToken) != nil {
		return nil, "", c.rest.MalformedResponse("body is not " + want)
	}
	return items, nextPageToken, nil
}

// readAll reads every page of a list, adding each page's token to its query.
// It returns every item or an error, never part of the list, since a caller
// reads one to learn that something is not on it.
func readAll[T any](ctx context.Context, c *Client, list listRequest) ([]T, error) {
	var all []T
	seen := make(map[string]bool)
	for range maxListPages {
		items, next, err := readPage[T](ctx, c, list)
		if err != nil {
			return nil, err
		}
		all = append(all, items...)
		if next == "" {
			return all, nil
		}
		if seen[next] {
			return nil, c.rest.MalformedResponse(list.items + " page token repeats")
		}
		seen[next] = true
		list.query.Set("pageToken", next)
	}
	return nil, c.rest.MalformedResponse(fmt.Sprintf("%s do not end after %d pages", list.items, maxListPages))
}
