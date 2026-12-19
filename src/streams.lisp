(in-package #:cl-libp2p)

(defclass peer-stream (gray:fundamental-binary-input-stream gray:fundamental-binary-output-stream)
  ((handle :initarg :handle :reader handle)
   (node :initarg :node :reader stream-node)))

(defun stream-peer (stream)
  (check-type stream peer-stream)
  (checked (ffi:peer (handle stream)) :stream-peer))

(defun close-stream (stream)
  (check-type stream peer-stream)
  (close stream))

(defun read-octets (stream bytes &key (start 0) (end (length bytes)) (timeout 10))
  "Read up to END - START octets. Return count, zero at EOF for nonempty spans."
  (check-type stream peer-stream)
  (checked (ffi:transfer (handle stream) :read bytes start end (ffi:milliseconds timeout)) :read))

(defun write-octets (stream bytes &key (start 0) (end (length bytes)) (timeout 10))
  "Return the number of octets accepted, possibly a partial write."
  (check-type stream peer-stream)
  (checked (ffi:transfer (handle stream) :write bytes start end (ffi:milliseconds timeout)) :write))

(defmacro with-open-stream ((var node address protocol &rest options) &body body)
  `(cl:with-open-stream (,var (open-stream ,node ,address ,protocol ,@options))
     ,@body))

(defmacro with-accepted-stream ((var node protocol &rest options) &body body)
  `(cl:with-open-stream (,var (accept-stream ,node ,protocol ,@options))
     ,@body))

(defmethod stream-element-type ((stream peer-stream)) '(unsigned-byte 8))

(defmethod open-stream-p ((stream peer-stream))
  (let ((node (stream-node stream)))
    (bt2:with-lock-held ((node-lock node))
      (and (not (failure node)) (call-next-method)))))

(defmethod close ((stream peer-stream) &key abort)
  (declare (ignore abort))
  (let ((status (ffi:release (handle stream))))
    (call-next-method)
    (unless (eq status :stale-handle) (checked status :close-stream) t)))

(defun octets (length)
  (make-array length :element-type '(unsigned-byte 8)))

(defmethod gray:stream-read-byte ((stream peer-stream))
  (let ((byte (octets 1)))
    (if (zerop (read-octets stream byte)) :eof (aref byte 0))))

(defmethod gray:stream-write-byte ((stream peer-stream) byte)
  (check-type byte (unsigned-byte 8))
  (let ((buffer (octets 1)))
    (setf (aref buffer 0) byte)
    (when (zerop (write-octets stream buffer)) (checked :io :write))
    byte))

;; For simple octet vectors pass each span directly to CFFI. Stage other
;; sequences through one bounded scratch buffer, including displaced arrays.
(defun transfer-sequence (stream sequence start end direction)
  (let* ((length (length sequence))
         (limit (or end length))
         (direct (typep sequence '(simple-array (unsigned-byte 8) (*)))))
    (unless (and (integerp start) (integerp limit) (<= 0 start limit length))
      (checked :invalid direction))
    (loop with buffer = (if direct sequence (octets (min ffi:+max-transfer+ (- limit start))))
          with pos = start
          while (< pos limit)
          for offset = (if direct pos 0)
          for size = (min ffi:+max-transfer+ (- limit pos))
          for stop = (+ offset size)
          do (ecase direction
               (:read
                (let ((n (read-octets stream buffer :start offset :end stop)))
                  (when (zerop n) (return pos))
                  (unless direct (replace sequence buffer :start1 pos :end2 n))
                  (incf pos n)))
               (:write
                (unless direct (replace buffer sequence :start2 pos :end2 (+ pos size)))
                (loop while (< offset stop)
                      for n = (write-octets stream buffer :start offset :end stop)
                      do (when (zerop n) (checked :io :write))
                         (incf offset n))
                (incf pos size)))
          finally (return pos))))

(defmethod gray:stream-read-sequence ((stream peer-stream) sequence start end &key &allow-other-keys)
  (transfer-sequence stream sequence start end :read))

(defmethod gray:stream-write-sequence ((stream peer-stream) sequence start end &key &allow-other-keys)
  (transfer-sequence stream sequence start end :write)
  sequence)

;; Writes go straight to the transport. There is no Lisp output buffer.
(defmethod gray:stream-finish-output ((stream peer-stream)) nil)
(defmethod gray:stream-force-output ((stream peer-stream)) nil)
(defmethod gray:stream-clear-output ((stream peer-stream)) nil)
