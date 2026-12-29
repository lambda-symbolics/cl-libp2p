(in-package #:cl-libp2p)

(defconstant +peer-limit+ 256)
(defconstant +address-limit+ 8)
(defconstant +metadata-limit+ 1024)

(defstruct (peer-entry (:constructor new-entry (id)))
  id addresses metadata
  (updated 0) (connections 0) last-connected last-disconnected)

;; Mutate entries only under NODE-LOCK. Order writes by sequence, not wall
;; time, so eviction is deterministic even within a single second.
(defun touch-peer (node id)
  (let* ((store (peerstore node)) (entry (gethash id store)))
    (unless entry
      (when (>= (hash-table-count store) +peer-limit+)
        (loop with oldest = nil
              for candidate being the hash-values of store
              when (or (null oldest) (< (peer-entry-updated candidate)
                                        (peer-entry-updated oldest)))
                do (setf oldest candidate)
              finally (remhash (peer-entry-id oldest) store)))
      (let ((key (copy-seq id)))
        (setf entry (new-entry key) (gethash key store) entry)))
    (setf (peer-entry-updated entry) (incf (peer-clock node)))
    entry))

(defun record-transition (node kind id)
  (let ((entry (touch-peer node id)))
    (ecase kind
      (:connected
       (incf (peer-entry-connections entry))
       (setf (peer-entry-last-connected entry) (get-universal-time)))
      (:disconnected
       (setf (peer-entry-last-disconnected entry) (get-universal-time))))))

(defun entry-peer (entry)
  (%peer (peer-entry-id entry) (first (peer-entry-addresses entry))))

(defun remember-peer (node source &key (metadata nil supplied-p))
  "Remember SOURCE and optionally set or clear its application metadata."
  (check-type metadata (or null string))
  (when (> (length metadata) +metadata-limit+) (checked :invalid :remember-peer))
  (let* ((peer (make-peer source)) (address (%peer-address peer))
         (data (copy-seq metadata)))
    (checked
     (bt2:with-lock-held ((node-lock node))
       (or (failure node)
           (let ((entry (touch-peer node (%peer-id peer))))
             (when address
               (let ((history (cons address (remove (multiaddress-text address)
                                                    (peer-entry-addresses entry)
                                                    :key #'multiaddress-text :test #'equal))))
                 (setf (peer-entry-addresses entry)
                       (subseq history 0 (min +address-limit+ (length history))))))
             (when supplied-p (setf (peer-entry-metadata entry) data))
             (entry-peer entry))))
     :remember-peer)))

(defun record-dial (node address)
  ;; Submission already succeeded. A concurrent close or a native-only
  ;; address spelling must not prevent the caller from receiving its request.
  (handler-case (remember-peer node address)
    (p2p-error () nil)))

(defun known-peers (node)
  "Return a snapshot of peers, most recently updated first."
  (bt2:with-lock-held ((node-lock node))
    (mapcar #'entry-peer
            (sort (loop for entry being the hash-values of (peerstore node) collect entry)
                  #'> :key #'peer-entry-updated))))

(defun peer-info (node source)
  "Return a snapshot of addresses, metadata and observed history, or NIL."
  (let ((id (peer-id (make-peer source))))
    (bt2:with-lock-held ((node-lock node))
      (let ((entry (gethash id (peerstore node))))
        (when entry
          (list :peer (entry-peer entry)
                :addresses (copy-list (peer-entry-addresses entry))
                :metadata (copy-seq (peer-entry-metadata entry))
                :connections (peer-entry-connections entry)
                :last-connected (peer-entry-last-connected entry)
                :last-disconnected (peer-entry-last-disconnected entry)))))))

(defun forget-peer (node source)
  "Remove a peer from local history without closing any connection."
  (let ((id (peer-id (make-peer source))))
    (bt2:with-lock-held ((node-lock node)) (remhash id (peerstore node)))))

(defun reconnect (node source &key (timeout 10))
  "Try remembered addresses newest first, sharing TIMEOUT across attempts."
  (ffi:milliseconds timeout)
  (let ((addresses (getf (peer-info node source) :addresses))
        (deadline (when timeout (+ (get-internal-real-time)
                                   (ceiling (* timeout internal-time-units-per-second))))))
    (unless addresses (checked :unknown-address :reconnect))
    (loop for (address . rest) on addresses
          for remaining = (when deadline (/ (- deadline (get-internal-real-time))
                                            internal-time-units-per-second))
          do (when (and remaining (not (plusp remaining))) (checked :timeout :reconnect))
             (handler-case (return (connect node address :timeout remaining))
               (p2p-error (c)
                 (unless (and rest (member (error-status c) '(:io :invalid)))
                   (error c)))))))