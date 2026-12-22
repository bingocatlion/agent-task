package httpapi

import (
	"io"
	"io/fs"
	"net/http"
	"time"

	"agentflow/internal/auth"
)

const runTransferAccessInterval = time.Second

// runTransferAccess refreshes the checks that passed in userAccessAuth and
// runWriteGuard. Streaming handlers use their original request to recheck
// credentials because its cached actor is only valid for the opening request.
// A scoped stream ends when the original Run moves to a different project,
// even when the current reader also has access to the new project.
func (d deps) runTransferAccess(r *http.Request, runID, projectID string) func() bool {
	authRequired := d.authRequired()
	if !authRequired && projectID == "" {
		return func() bool { return r.Context().Err() == nil }
	}
	nextCheck := time.Now().Add(runTransferAccessInterval)
	return func() bool {
		if r.Context().Err() != nil {
			return false
		}
		if now := time.Now(); now.Before(nextCheck) {
			return true
		}
		var user *auth.User
		if authRequired {
			var valid bool
			user, valid = d.readRequestCredential(r, true)
			if !valid {
				return false
			}
		}
		run, found, err := d.runAccessStore().RunAccess(runID)
		if err != nil || !found || (projectID != "" && run.ProjectID != projectID) {
			return false
		}
		if !authRequired {
			nextCheck = time.Now().Add(runTransferAccessInterval)
			return true
		}
		allowed := false
		switch {
		case run.PersonalWorkspace:
			allowed = user.ID > 0 && run.ResponsibleUserID == user.ID
		case d.currentPlatformAdmin(user.LoginName, user.ID):
			allowed = true
		case run.ProjectID == "":
			allowed = run.ResponsibleUserID == user.ID
		default:
			project, found, err := d.projectAccessStore().ProjectMembership(run.ProjectID)
			allowed = err == nil && found && (!d.fixedExecution && projectOpen(project) || project.HasMember(user.ID))
		}
		if allowed {
			nextCheck = time.Now().Add(runTransferAccessInterval)
		}
		return allowed
	}
}

type authorizedArtifactReader struct {
	io.ReadSeeker
	allowed func() bool
}

func (r authorizedArtifactReader) Read(p []byte) (int, error) {
	if !r.allowed() {
		// ServeContent stops the copy. The advertised Content-Length
		// lets browsers and SDKs detect that the file was interrupted.
		return 0, fs.ErrPermission
	}
	return r.ReadSeeker.Read(p)
}
