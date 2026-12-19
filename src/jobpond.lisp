(defpackage #:cl-libp2p.jobpond
  (:use #:cl)
  (:export #:send-event #:submit-event #:protocol-executor))
(in-package #:cl-libp2p.jobpond)

(defun send-event (event mailbox &key id sender receiver)
  "Send a portable event record. Reuse ID when retrying the same delivery."
  (let ((payload (etypecase event
                   (p2p:peer-connected (list :connected (p2p:peer-id event)))
                   (p2p:peer-disconnected (list :disconnected (p2p:peer-id event)))
                   (p2p:event-overflow (list :overflow)))))
    (cl-jobpond:mailbox-send mailbox :id id :sender sender :receiver receiver
                                    :payload payload)))

(defun submit-event (event pool handler)
  "Run HANDLER on EVENT in the caller's bounded pool. Return the job.
The caller still owns EVENT if admission fails."
  (check-type event p2p:event)
  (cl-jobpond:job-pool-submit pool (lambda (job)
                                     (declare (ignore job))
                                     (funcall handler event))
                              :name "libp2p event"))

(defun protocol-executor (pool)
  "Return a REGISTER-PROTOCOL executor backed by POOL."
  (lambda (thunk)
    (cl-jobpond:job-pool-submit pool (lambda (job)
                                     (declare (ignore job))
                                     (funcall thunk))
                               :name "libp2p protocol")))
