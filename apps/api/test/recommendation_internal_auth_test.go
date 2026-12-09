package test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	infrajwt "github.com/Git-cjc/pulsefeed/internal/infra/jwt"
)

func TestRecommendationInternalRoutesRequireServiceToken(t *testing.T) {
	jwtManager, err := infrajwt.NewManager("test-secret", "15m")
	if err != nil {
		t.Fatalf("new jwt manager: %v", err)
	}
	userJWT := signTestToken(t, jwtManager, 42)

	routes := []struct {
		path string
		body string
		want int
	}{
		{"/internal/recommendation-candidates", `{"user_id":42,"scene":"recommend","limit":2}`, http.StatusOK},
		{"/internal/exposure-decisions", `{"user_id":42,"scene":"recommend","video_ids":[1]}`, http.StatusOK},
		{"/internal/exposures", `{"user_id":42,"scene":"recommend","video_ids":[1]}`, http.StatusCreated},
	}
	for _, route := range routes {
		for _, auth := range []struct {
			name          string
			internalToken string
			userToken     string
			want          int
		}{
			{"missing token", "", "", http.StatusUnauthorized},
			{"wrong token", "wrong-token", "", http.StatusUnauthorized},
			{"user JWT only", "", userJWT, http.StatusUnauthorized},
			{"correct token", testInternalToken, "", route.want},
		} {
			t.Run(route.path+"/"+auth.name, func(t *testing.T) {
				request := httptest.NewRequest(http.MethodPost, route.path, strings.NewReader(route.body))
				request.Header.Set("Content-Type", "application/json")
				if auth.internalToken != "" {
					request.Header.Set("X-Internal-Token", auth.internalToken)
				}
				if auth.userToken != "" {
					request.Header.Set("Authorization", "Bearer "+auth.userToken)
				}
				response := httptest.NewRecorder()
				newRecommendationRouter().ServeHTTP(response, request)
				if response.Code != auth.want {
					t.Fatalf("status = %d, want %d: %s", response.Code, auth.want, response.Body.String())
				}
			})
		}
	}
}
