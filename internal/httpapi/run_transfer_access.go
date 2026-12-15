package httpapi

import (
	"io"
	"io/fs"
	"net/http"
	"time"
)

const runTransferAccessInterval = time.Second

// runTransferAccess refreshes the checks that passed in userAccessAuth and
// runWriteGuard. Streaming handlers use their original request to recheck
// credentials because its cached actor is only valid for the opening request.
func (d deps) runTransferAccess(r *http.Request, runID string) func() bool {
	if !d.authRequired() {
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
		user, valid := d.readRequestCredential(r, true)
		if !valid {
			return false
		}
		run, found, err := d.runAccessStore().RunAccess(runID)
		if err != nil || !found {
			return false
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
