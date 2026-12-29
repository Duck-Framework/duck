"""
Database connection lifecycle hooks for Duck or Django views.

This module provides explicit, manually-invoked hooks to manage the database
connection lifecycle, mirroring Django's behavior. These are especially useful
in views, background tasks, or custom frameworks where automatic connection
cleanup may not apply or fine-grained control is required.

Supports both synchronous and asynchronous execution contexts.
"""

from typing import Callable, TypeVar
from functools import wraps

from django.db import connections
from django.core.exceptions import ImproperlyConfigured

from duck.contrib.sync import ensure_async


T = TypeVar("T")


def release_on_exit(func: Callable[..., T]) -> Callable[..., T]:
    """
    Wrap a callable to release idle DB connections after it runs.

    Args:
        func: Sync callable run in a pool thread.

    Returns:
        The wrapped callable.
    """

    @wraps(func)
    def run_and_release(*args, **kwargs) -> T:
        # Run the task
        try:
            return func(*args, **kwargs)

        # Release only idle, already-open connections
        finally:
            try:
                for conn in connections.all(initialized_only=True):
                    if conn.connection and not conn.in_atomic_block and conn.autocommit:
                        conn.close()

            # Skip when Django DB isn't in use
            except (ImproperlyConfigured, KeyError):
                pass

    return run_and_release


def close_old_connections():
    """
    Close any unusable or obsolete database connections.

    This function safely closes any DB connections that are:
    - broken,
    - timed out (exceeded CONN_MAX_AGE),
    - or associated with outdated threads or processes.

    Should be called at the end of a request or task, mimicking what Django does.
    """
    try:
        from django.db import close_old_connections as _close_old_connections

        # Close old conns
        _close_old_connections()

    except (ImproperlyConfigured, KeyError, ImportError):
        # User not using Django DB models, keyerror is raised when importing Django settings
        # Importing Django settings module failed, partially means the Django DB is not being used by the user    
        pass


def close_current_connection():
    """
    Closes current DB connection if available.
    """
    try:
        from django.db import connection
        connection.close()
    except (ImproperlyConfigured, KeyError, ImportError):
        # User not using Django DB models, keyerror is raised when importing Django settings
        # Importing Django settings module failed, partially means the Django DB is not being used by the user    
        pass
    

def view_wrapper(handler):
    """
    Wraps a synchronous view or handler with DB connection lifecycle cleanup.

    Ensures `close_old_connections()` is called both before and after
    the view is executed.

    Args:
        handler (Callable): The synchronous view or function to wrap.

    Returns:
        Callable: A wrapped view that handles DB connection cleanup.
    """
    def wrapped_db_hook(*args, **kwargs):
        try:
            # Before request hook
            close_old_connections()

            # Return result from handler
            return handler(*args, **kwargs)
        
        finally:
            # After request hook
            close_current_connection()

    return wrapped_db_hook


def async_view_wrapper(handler):
    """
    Wraps an asynchronous view or handler with DB connection lifecycle cleanup.

    Ensures `close_old_connections()` is called both before and after
    the view is executed, using `ensure_async()` to avoid
    blocking the event loop.

    Args:
        handler (Callable): The async view or function to wrap.

    Returns:
        Awaitable: A wrapped coroutine with DB connection cleanup.
    """
    async def wrapped_db_hook(*args, **kwargs):
        # This wrapper only close db connections for any thread the sync_to_async code.
        # doesn't mean the handler will use the current thread connection. As threads 
        # are reused, the thread's connection may be used by another sync_to_async db function.
        # This mean the reused threads' connections get a chance for cleanup at different intervals.
        try:
            # Skip cleanup i.e., async_close_old_connections(), `release_on_exit` closes connections after each pool task
            return await handler(*args, **kwargs)
        
        finally:
            # Ignore async_close_current_connection() as it may close important connections as the func
            # is run in any thread
            pass

    return wrapped_db_hook


# Define some async functions
async_close_old_connections = ensure_async(close_old_connections)
async_close_current_connection = ensure_async(close_current_connection)
