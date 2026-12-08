package com.zubova.asynctaskservice.repository;

import com.zubova.asynctaskservice.model.Task;
import com.zubova.asynctaskservice.model.TaskStatus;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface TaskRepository extends JpaRepository<Task, Long> {

    Optional<Task> findByEventId(UUID eventId);

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(value = """
            INSERT INTO tasks (event_id, name, duration, max_attempts)
            VALUES (:eventId, :name, :duration, :maxAttempts)
            ON CONFLICT (event_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(
            @Param("eventId") UUID eventId,
            @Param("name") String name,
            @Param("duration") long duration,
            @Param("maxAttempts") int maxAttempts
    );

    @Query(value = """
            SELECT *
            FROM tasks
            WHERE status = 'NEW'
              AND (next_retry_at IS NULL OR next_retry_at <= CURRENT_TIMESTAMP)
              AND attempts < max_attempts
            ORDER BY id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    Optional<Task> findAndLockFirstNewTask();

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(value = """
            UPDATE tasks
            SET progress = :progress, version = version + 1
            WHERE id = :id
              AND execution_id = :executionId
              AND status = 'IN_PROGRESS'
              AND lease_until > clock_timestamp()
              AND progress <= :progress
            """, nativeQuery = true)
    int updateProgress(
            @Param("id") Long id,
            @Param("executionId") UUID executionId,
            @Param("progress") int progress
    );

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(value = """
            UPDATE tasks
            SET status = :newStatus,
                progress = GREATEST(progress, :progress),
                result = :result,
                finished_at = clock_timestamp(),
                lease_until = NULL,
                next_retry_at = NULL,
                version = version + 1
            WHERE id = :id
              AND execution_id = :executionId
              AND status = 'IN_PROGRESS'
              AND lease_until > clock_timestamp()
            """, nativeQuery = true)
    int finishExecution(
            @Param("id") Long id,
            @Param("executionId") UUID executionId,
            @Param("newStatus") String newStatus,
            @Param("progress") int progress,
            @Param("result") String result
    );

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT t FROM Task t WHERE t.id = :id")
    Optional<Task> findByIdForUpdate(@Param("id") Long id);

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(value = """
            UPDATE tasks
            SET lease_until = clock_timestamp() + :leaseDurationMs * INTERVAL '1 millisecond', version = version + 1
            WHERE id = :id
              AND execution_id = :executionId
              AND status = 'IN_PROGRESS'
              AND lease_until > clock_timestamp()
            """, nativeQuery = true)
    int updateLeaseUntil(
            @Param("id") Long id,
            @Param("executionId") UUID executionId,
            @Param("leaseDurationMs") long leaseDurationMs
    );

    @Query("SELECT instant")
    Instant currentTime();

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(value = """
            WITH expired AS (
                SELECT id
                FROM tasks
                WHERE status = 'IN_PROGRESS'
                  AND lease_until <= CURRENT_TIMESTAMP
                ORDER BY lease_until, id
                LIMIT 100
                FOR UPDATE SKIP LOCKED
            )
            UPDATE tasks t
            SET status = CASE
                    WHEN t.attempts < t.max_attempts THEN 'NEW'
                    ELSE 'FAILED'
                END,
                execution_id = NULL,
                lease_until = NULL,
                next_retry_at = CASE
                    WHEN t.attempts < t.max_attempts
                        THEN CURRENT_TIMESTAMP + :retryDelayMs * INTERVAL '1 millisecond'
                    ELSE NULL
                END,
                started_at = CASE
                    WHEN t.attempts < t.max_attempts THEN NULL
                    ELSE t.started_at
                END,
                finished_at = CASE
                    WHEN t.attempts >= t.max_attempts THEN CURRENT_TIMESTAMP
                    ELSE NULL
                END,
                progress = CASE
                    WHEN t.attempts < t.max_attempts THEN 0
                    ELSE t.progress
                END,
                result = 'Истекло время владения задачей',
                version = t.version + 1
            FROM expired e
            WHERE t.id = e.id
              AND t.status = 'IN_PROGRESS'
              AND t.lease_until <= CURRENT_TIMESTAMP
            """, nativeQuery = true)
    int recoverExpiredTasks(@Param("retryDelayMs") long retryDelayMs);

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(value = """
            UPDATE tasks
            SET status = CASE
                    WHEN attempts < max_attempts THEN 'NEW'
                    ELSE 'FAILED'
                END,
                execution_id = NULL,
                lease_until = NULL,
                next_retry_at = CASE
                    WHEN attempts < max_attempts
                        THEN clock_timestamp() + :retryDelayMs * INTERVAL '1 millisecond'
                    ELSE NULL
                END,
                started_at = CASE
                    WHEN attempts < max_attempts THEN NULL
                    ELSE started_at
                END,
                finished_at = CASE
                    WHEN attempts >= max_attempts THEN clock_timestamp()
                    ELSE NULL
                END,
                progress = CASE
                    WHEN attempts < max_attempts THEN 0
                    ELSE progress
                END,
                result = :result,
                version = version + 1
            WHERE id = :id
              AND execution_id = :executionId
              AND status = 'IN_PROGRESS'
              AND lease_until > clock_timestamp()
            """, nativeQuery = true)
    int handleRetryableFailure(
            @Param("id") Long id,
            @Param("executionId") UUID executionId,
            @Param("result") String result,
            @Param("retryDelayMs") long retryDelayMs
    );

    @Transactional(readOnly = true, timeout = 5)
    long countByStatus(TaskStatus status);

    @Transactional(readOnly = true, timeout = 5)
    @Query(value = """
            SELECT CAST(COALESCE(EXTRACT(EPOCH FROM (
                CURRENT_TIMESTAMP - MIN(GREATEST(created_at, COALESCE(next_retry_at, created_at)))
            )), 0) AS double precision)
            FROM tasks
            WHERE status = 'NEW'
              AND (next_retry_at IS NULL OR next_retry_at <= CURRENT_TIMESTAMP)
              AND attempts < max_attempts
            """, nativeQuery = true)
    double findOldestReadyTaskAge();

    @Transactional(readOnly = true, timeout = 5)
    @Query(value = """
            SELECT CAST(COALESCE(EXTRACT(EPOCH FROM (
                CURRENT_TIMESTAMP - MIN(created_at)
            )), 0) AS double precision)
            FROM tasks
            WHERE status IN ('NEW', 'IN_PROGRESS')
            """, nativeQuery = true)
    double findOldestUnfinishedTaskAge();

    @Transactional(readOnly = true, timeout = 5)
    @Query(value = """
            SELECT COUNT(*)
            FROM tasks
            WHERE status = 'IN_PROGRESS'
              AND lease_until <= CURRENT_TIMESTAMP
            """, nativeQuery = true)
    long countExpiredTasks();

}