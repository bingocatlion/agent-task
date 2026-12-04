INSERT INTO command_receipts(project,principal,kind,request_id,fingerprint,credential_fingerprint,body)
SELECT project,actor,'create-tasks',request_id,fingerprint,'',CAST(response AS BLOB) FROM task_create_receipts;

INSERT INTO command_receipts(project,principal,kind,request_id,fingerprint,credential_fingerprint,body)
SELECT project,actor,'review-task',request_id,fingerprint,'',CAST(response AS BLOB) FROM review_requests;

INSERT INTO command_receipts(project,principal,kind,request_id,fingerprint,credential_fingerprint,body)
SELECT project,actor,'release-task',request_id,fingerprint,'',CAST(response AS BLOB) FROM task_release_receipts;
