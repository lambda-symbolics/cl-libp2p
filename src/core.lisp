(defpackage #:cl-libp2p
  (:nicknames #:p2p)
  (:use #:cl)
  (:local-nicknames (#:ffi #:cl-libp2p.ffi) (#:gray #:trivial-gray-streams))
  (:shadow #:with-open-stream)
  (:export #:node #:make-node #:with-node #:node-address #:close-node
           #:generate-identity #:import-identity #:export-identity
           #:known-peers #:remember-peer #:forget-peer #:peer-info #:reconnect
           #:identify #:identity-info #:identity-agent #:identity-protocol #:identity-observed
           #:identity-listen #:identity-supports #:ping #:disconnect #:mdns-peers
           #:kad-add #:kad-bootstrap #:kad-find #:kad-peers #:relay-reserve #:relay-addresses
           #:autonat-status #:subscribe #:unsubscribe #:publish #:receive-message
           #:node-stats #:node-logs
           #:with-open-stream #:with-accepted-stream #:define-protocol #:do-events
           #:multiaddress #:address-string #:make-peer #:peer-id #:addresses #:connected-peers
           #:timeout #:closed #:busy #:cancelled
           #:register-protocol #:connect #:connect-async
           #:open-stream #:open-stream-async #:accept-stream #:accept-stream-async
           #:peer-stream #:stream-peer #:read-octets #:write-octets #:close-stream
           #:request #:request-id #:request-ready-p #:await #:cancel
           #:next-event #:event #:peer-connected #:peer-disconnected #:event-overflow #:peer
           #:p2p-error #:error-status #:error-operation #:unsupported-protocol))
(in-package #:cl-libp2p)

(define-condition p2p-error (error)
  ((status :initarg :status :reader error-status)
   (operation :initarg :operation :reader error-operation))
  (:report (lambda (c s)
             (format s "libp2p ~A: ~A" (error-operation c) (error-status c)))))
(define-condition timeout (p2p-error) ())
(define-condition closed (p2p-error) ())
(define-condition busy (p2p-error) ())
(define-condition cancelled (p2p-error) ())
(define-condition unsupported-protocol (p2p-error) ())

(defun checked (value operation)
  (when (keywordp value)
    (error (case value
             ((:stale-handle :closed) 'closed) (:timeout 'timeout) (:busy 'busy)
             (:unsupported 'unsupported-protocol) (:cancelled 'cancelled) (t 'p2p-error))
           :operation operation :status value))
  value)

(defconstant +event-capacity+ 64)

(defclass node ()
  ((handle :initarg :handle :reader handle)
   (local-peer :initarg :peer :reader local-peer)
   (registration-lock :initform (bt2:make-lock) :reader registration-lock)
   (stopping :initform (bt2:make-condition-variable) :reader stopping)
   (lock :initform (bt2:make-lock) :reader node-lock)
   (dispatcher :accessor dispatcher)
   (failure :initform nil :accessor failure)
   (requests :initform (make-hash-table) :reader requests)
   (peerstore :initform (make-hash-table :test 'equal) :reader peerstore)
   (peer-clock :initform 0 :accessor peer-clock)
   (handlers :initform (make-hash-table :test 'equal) :reader handlers)
   (events :initform (make-array +event-capacity+ :initial-element nil) :reader events)
   (head :initform 0 :accessor event-head)
   (count :initform 0 :accessor event-count)
   (available :initform (bt2:make-condition-variable) :reader available)))

(defclass event () ())
(defclass peer-event (event) ((peer :initarg :peer :reader peer)))
(defclass peer-connected (peer-event) ())
(defclass peer-disconnected (peer-event) ())
(defclass event-overflow (event) ())