package router

import (
	"github.com/gin-gonic/gin"

	"github.com/mkh1117/job-platform/internal/handler/http"
)

func Setup(jobHandler *http.JobHandler,) *gin.Engine {

	r := gin.Default()

	v1 := r.Group("/api/v1")
	{
		v1.POST("/jobs", jobHandler.Create)
		v1.GET("/jobs", jobHandler.List)
		v1.GET("/jobs/:id", jobHandler.GetByID)
		v1.POST("/jobs/:id/retry", jobHandler.Retry)
	}

	return r
}