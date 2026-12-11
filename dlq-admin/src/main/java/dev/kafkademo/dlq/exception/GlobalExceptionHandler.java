package dev.kafkademo.dlq.exception;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

/** The single error path: every failure becomes an RFC 7807 ProblemDetail with an errorCode. */
@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(DeadLetterNotFoundException.class)
    public ResponseEntity<ProblemDetail> handleNotFound(DeadLetterNotFoundException ex) {
        return problem(HttpStatus.NOT_FOUND, "Dead Letter Not Found", "DEAD_LETTER_NOT_FOUND", ex);
    }

    @ExceptionHandler(DeadLetterAlreadyHandledException.class)
    public ResponseEntity<ProblemDetail> handleAlreadyHandled(
            DeadLetterAlreadyHandledException ex) {
        return problem(HttpStatus.CONFLICT, "Already Handled", "DEAD_LETTER_ALREADY_HANDLED", ex);
    }

    @ExceptionHandler(UndecodablePayloadException.class)
    public ResponseEntity<ProblemDetail> handleUndecodable(UndecodablePayloadException ex) {
        return problem(HttpStatus.CONFLICT, "Payload Not Replayable", "PAYLOAD_UNDECODABLE", ex);
    }

    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    public ResponseEntity<ProblemDetail> handleTypeMismatch(
            MethodArgumentTypeMismatchException ex) {
        ProblemDetail problem =
                ProblemDetail.forStatusAndDetail(
                        HttpStatus.BAD_REQUEST, "Invalid value for " + ex.getName());
        problem.setTitle("Invalid Request");
        problem.setProperty("errorCode", "VALIDATION_FAILURE");
        return ResponseEntity.badRequest().body(problem);
    }

    @ExceptionHandler(ReplayFailedException.class)
    public ResponseEntity<ProblemDetail> handleReplayFailed(ReplayFailedException ex) {
        log.error("Replay failed", ex);
        return problem(HttpStatus.SERVICE_UNAVAILABLE, "Replay Failed", "REPLAY_FAILED", ex);
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ProblemDetail> handleUnexpected(Exception ex) {
        log.error("Unhandled exception", ex);
        ProblemDetail problem =
                ProblemDetail.forStatusAndDetail(
                        HttpStatus.INTERNAL_SERVER_ERROR, "An unexpected error occurred");
        problem.setTitle("Internal Server Error");
        problem.setProperty("errorCode", "INTERNAL_ERROR");
        return ResponseEntity.internalServerError().body(problem);
    }

    private static ResponseEntity<ProblemDetail> problem(
            HttpStatus status, String title, String errorCode, RuntimeException ex) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, ex.getMessage());
        problem.setTitle(title);
        problem.setProperty("errorCode", errorCode);
        return ResponseEntity.status(status).body(problem);
    }
}
