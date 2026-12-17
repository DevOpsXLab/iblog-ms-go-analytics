// Package grpcapi exposes the analytics context as AnalyticsService.
package grpcapi

import (
	"context"

	analyticsv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/analytics/v1"
	"github.com/iBlog/iblog-ms-go-analytics/internal/application"
	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/stats"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/jwtx"
	"github.com/iBlog/iblog-ms-go-analytics/internal/interfaces/grpcx"
)

type Server struct {
	analyticsv1.UnimplementedAnalyticsServiceServer
	App *application.Service
}

// viewer is the signed-in user, or 0 for anonymous tracking.
func viewer(ctx context.Context) int64 {
	if c := grpcx.Claims(ctx); c != nil {
		return c.UserID
	}
	return 0
}

func (s *Server) TrackView(ctx context.Context, r *analyticsv1.TrackViewRequest) (*analyticsv1.TrackViewResponse, error) {
	return &analyticsv1.TrackViewResponse{}, s.App.TrackView(ctx, viewer(ctx), r.GetPostId(), r.GetSessionId(), r.GetReferrer())
}

func (s *Server) TrackRead(ctx context.Context, r *analyticsv1.TrackReadRequest) (*analyticsv1.TrackReadResponse, error) {
	return &analyticsv1.TrackReadResponse{}, s.App.TrackRead(ctx, viewer(ctx), r.GetPostId(), r.GetSessionId(), int(r.GetSeconds()))
}

func dayProto(d stats.Day) *analyticsv1.DayStats {
	out := &analyticsv1.DayStats{Views: d.Views, UniqueViewers: d.Unique, Reads: d.Reads, ReadSeconds: d.ReadSeconds,
		Likes: d.Likes, Claps: d.Claps, Comments: d.Comments, NewUsers: d.NewUsers, NewPosts: d.NewPosts}
	if !d.Day.IsZero() {
		out.Day = stats.DayString(d.Day)
	}
	return out
}

func (s *Server) PostStats(ctx context.Context, r *analyticsv1.PostStatsRequest) (*analyticsv1.PostStatsResponse, error) {
	c, err := grpcx.RequireUser(ctx)
	if err != nil {
		return nil, err
	}
	staff, err := caller(ctx, c)
	if err != nil {
		return nil, err
	}
	days, total, err := s.App.PostStats(ctx, staff, r.GetPostId(), r.GetFrom(), r.GetTo())
	if err != nil {
		return nil, err
	}
	out := make([]*analyticsv1.DayStats, len(days))
	for i, d := range days {
		out[i] = dayProto(d)
	}
	return &analyticsv1.PostStatsResponse{Days: out, Total: dayProto(total)}, nil
}

func (s *Server) AuthorStats(ctx context.Context, r *analyticsv1.AuthorStatsRequest) (*analyticsv1.AuthorStatsResponse, error) {
	c, err := grpcx.RequireUser(ctx)
	if err != nil {
		return nil, err
	}
	posts, total, err := s.App.AuthorStats(ctx, c.UserID, r.GetFrom(), r.GetTo())
	if err != nil {
		return nil, err
	}
	out := make([]*analyticsv1.PostTotal, len(posts))
	for i, p := range posts {
		out[i] = &analyticsv1.PostTotal{PostId: p.PostID, Total: dayProto(p.Total)}
	}
	return &analyticsv1.AuthorStatsResponse{Posts: out, Total: dayProto(total)}, nil
}

func (s *Server) Trending(ctx context.Context, r *analyticsv1.TrendingRequest) (*analyticsv1.TrendingResponse, error) {
	days, limit := int(r.GetDays()), int(r.GetLimit())
	if days == 0 {
		days = 7
	}
	if limit == 0 {
		limit = 10
	}
	ps, err := s.App.Trending(ctx, days, limit)
	if err != nil {
		return nil, err
	}
	out := make([]*analyticsv1.TrendingPost, len(ps))
	for i, p := range ps {
		out[i] = &analyticsv1.TrendingPost{PostId: p.PostID, Views: p.Views}
	}
	return &analyticsv1.TrendingResponse{Posts: out}, nil
}

func (s *Server) SiteStats(ctx context.Context, r *analyticsv1.SiteStatsRequest) (*analyticsv1.SiteStatsResponse, error) {
	c, err := grpcx.RequireUser(ctx)
	if err != nil {
		return nil, err
	}
	staff, err := caller(ctx, c)
	if err != nil {
		return nil, err
	}
	days, total, err := s.App.SiteStats(ctx, staff, r.GetFrom(), r.GetTo())
	if err != nil {
		return nil, err
	}
	out := make([]*analyticsv1.DayStats, len(days))
	for i, d := range days {
		out[i] = dayProto(d)
	}
	return &analyticsv1.SiteStatsResponse{Days: out, Total: dayProto(total)}, nil
}

func (s *Server) SiteTotals(ctx context.Context, _ *analyticsv1.SiteTotalsRequest) (*analyticsv1.SiteTotalsResponse, error) {
	c, err := grpcx.RequireUser(ctx)
	if err != nil {
		return nil, err
	}
	staff, err := caller(ctx, c)
	if err != nil {
		return nil, err
	}
	total, err := s.App.SiteTotals(ctx, staff)
	if err != nil {
		return nil, err
	}
	return &analyticsv1.SiteTotalsResponse{Total: dayProto(total)}, nil
}

func (s *Server) GetPostViews(ctx context.Context, r *analyticsv1.GetPostViewsRequest) (*analyticsv1.GetPostViewsResponse, error) {
	v, err := s.App.PostViews(ctx, r.GetPostIds())
	if err != nil {
		return nil, err
	}
	return &analyticsv1.GetPostViewsResponse{Views: v}, nil
}

func (s *Server) TrackClientEvent(ctx context.Context, r *analyticsv1.TrackClientEventRequest) (*analyticsv1.TrackClientEventResponse, error) {
	return &analyticsv1.TrackClientEventResponse{}, s.App.TrackClientEvent(ctx, viewer(ctx), stats.ClientEvent{
		Name: r.GetName(), Visitor: r.GetVisitor(), Path: r.GetPath(), PostID: r.GetPostId(), Value: int(r.GetValue()),
		Lang: r.GetLang(), Referrer: r.GetReferrer(),
	})
}

func (s *Server) ProductReport(ctx context.Context, r *analyticsv1.ProductReportRequest) (*analyticsv1.ProductReportResponse, error) {
	c, err := grpcx.RequireUser(ctx)
	if err != nil {
		return nil, err
	}
	staff, err := caller(ctx, c)
	if err != nil {
		return nil, err
	}
	p, err := s.App.ProductReport(ctx, staff, int(r.GetDays()))
	if err != nil {
		return nil, err
	}
	days := func(ds []stats.DayCount) []*analyticsv1.DayCount {
		out := make([]*analyticsv1.DayCount, len(ds))
		for i, d := range ds {
			out[i] = &analyticsv1.DayCount{Day: stats.DayString(d.Day), Count: d.Count}
		}
		return out
	}
	keys := func(ks []stats.KeyCount) []*analyticsv1.KeyCount {
		out := make([]*analyticsv1.KeyCount, len(ks))
		for i, k := range ks {
			out[i] = &analyticsv1.KeyCount{Key: k.Key, Count: k.Count}
		}
		return out
	}
	out := &analyticsv1.ProductReportResponse{Days: int32(p.Days), Dau: days(p.DAU), Wau: p.WAU, Mau: p.MAU, Signups: days(p.Signups),
		AvgReadSeconds: p.AvgReadSeconds, TotalReadHours: p.ReadHours, TopPaths: keys(p.TopPaths), Languages: keys(p.Languages),
		Retention: &analyticsv1.Retention{Cohort: p.Cohort, D1: p.D1, D7: p.D7, D30: p.D30}}
	for _, f := range p.Funnel {
		out.Funnel = append(out.Funnel, &analyticsv1.FunnelStep{Step: f.Key, Count: f.Count})
	}
	return out, nil
}

// caller is c as the application sees it: Admin holds stats.read (by
// permission or policy).
func caller(ctx context.Context, c *jwtx.Claims) (application.Caller, error) {
	ok, err := grpcx.Authorize(ctx, c, "stats", "read", 0)
	return application.Caller{UserID: c.UserID, Admin: ok}, err
}
