import os
import logging
import psycopg2
from psycopg2 import pool, extras
from contextlib import contextmanager
from typing import Dict, List, Optional, Any, Tuple
import uuid
from datetime import datetime
import json

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class PostgresChatDatabase:
    """PostgreSQL database handler for chat application"""
    
    def __init__(self, config: Dict[str, Any] = None):
        """Initialize database connection pool"""
        if config is None:
            config = {
                'host': os.getenv('DB_HOST', 'localhost'),
                'port': int(os.getenv('DB_PORT', '5432')),
                'database': os.getenv('DB_NAME', 'chatapp'),
                'user': os.getenv('DB_USER', 'chatuser'),
                'password': os.getenv('DB_PASSWORD', 'chatpass123')
            }
        
        self.config = config
        self.connection_pool = None
        self._initialize_pool()
    
    def _initialize_pool(self):
        """Initialize connection pool"""
        try:
            self.connection_pool = psycopg2.pool.ThreadedConnectionPool(
                minconn=1,
                maxconn=20,
                **self.config
            )
            logger.info("Database connection pool initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize database pool: {e}")
            raise
    
    @contextmanager
    def get_connection(self):
        """Context manager for database connections"""
        connection = None
        try:
            connection = self.connection_pool.getconn()
            yield connection
        except Exception as e:
            if connection:
                connection.rollback()
            logger.error(f"Database operation failed: {e}")
            raise
        finally:
            if connection:
                self.connection_pool.putconn(connection)
    
    def execute_query(self, query: str, params: tuple = None, fetch: bool = False) -> Optional[List[Dict]]:
        """Execute a query and optionally fetch results"""
        with self.get_connection() as conn:
            with conn.cursor(cursor_factory=extras.RealDictCursor) as cursor:
                cursor.execute(query, params)
                if fetch:
                    return [dict(row) for row in cursor.fetchall()]
                conn.commit()
                return None
    
    def execute_many(self, query: str, params_list: List[tuple]) -> None:
        """Execute query with multiple parameter sets"""
        with self.get_connection() as conn:
            with conn.cursor() as cursor:
                cursor.executemany(query, params_list)
                conn.commit()
    
    # User Management Methods
    def create_user(self, username: str, email: str, display_name: str, password_hash: str) -> Optional[str]:
        """Create a new user"""
        query = """
            INSERT INTO users (username, email, display_name, password_hash)
            VALUES (%s, %s, %s, %s)
            RETURNING id
        """
        try:
            result = self.execute_query(query, (username, email, display_name, password_hash), fetch=True)
            if result:
                user_id = str(result[0]['id'])
                logger.info(f"User created successfully: {username} (ID: {user_id})")
                return user_id
        except psycopg2.IntegrityError as e:
            logger.error(f"User creation failed - duplicate data: {e}")
        except Exception as e:
            logger.error(f"User creation failed: {e}")
        return None
    
    def get_user_by_username(self, username: str) -> Optional[Dict]:
        """Get user by username"""
        query = "SELECT * FROM users WHERE username = %s AND is_active = true"
        result = self.execute_query(query, (username,), fetch=True)
        return result[0] if result else None
    
    def get_user_by_id(self, user_id: str) -> Optional[Dict]:
        """Get user by ID"""
        query = "SELECT * FROM users WHERE id = %s AND is_active = true"
        result = self.execute_query(query, (user_id,), fetch=True)
        return result[0] if result else None
    
    def update_user(self, user_id: str, **kwargs) -> bool:
        """Update user information"""
        if not kwargs:
            return False
        
        # Build dynamic update query
        set_clause = ", ".join([f"{key} = %s" for key in kwargs.keys()])
        query = f"UPDATE users SET {set_clause} WHERE id = %s"
        params = list(kwargs.values()) + [user_id]
        
        try:
            self.execute_query(query, tuple(params))
            logger.info(f"User updated successfully: {user_id}")
            return True
        except Exception as e:
            logger.error(f"User update failed: {e}")
            return False
    
    # Group Management Methods
    def create_group(self, name: str, created_by: str, description: str = None, is_private: bool = False, max_members: int = 100) -> Optional[str]:
        """Create a new group"""
        query = """
            INSERT INTO groups (name, description, created_by, is_private, max_members)
            VALUES (%s, %s, %s, %s, %s)
            RETURNING id
        """
        try:
            result = self.execute_query(query, (name, description, created_by, is_private, max_members), fetch=True)
            if result:
                group_id = str(result[0]['id'])
                # Add creator as admin
                self.add_user_to_group(group_id, created_by, 'admin')
                logger.info(f"Group created successfully: {name} (ID: {group_id})")
                return group_id
        except Exception as e:
            logger.error(f"Group creation failed: {e}")
        return None
    
    def get_group_by_id(self, group_id: str) -> Optional[Dict]:
        """Get group by ID"""
        query = "SELECT * FROM groups WHERE id = %s"
        result = self.execute_query(query, (group_id,), fetch=True)
        return result[0] if result else None
    
    def get_groups_for_user(self, user_id: str) -> List[Dict]:
        """Get all groups for a user"""
        query = """
            SELECT g.*, gm.role, gm.joined_at
            FROM groups g
            JOIN group_members gm ON g.id = gm.group_id
            WHERE gm.user_id = %s
            ORDER BY g.name
        """
        return self.execute_query(query, (user_id,), fetch=True) or []
    
    def get_public_groups(self, limit: int = 50) -> List[Dict]:
        """Get public groups"""
        query = """
            SELECT g.*, u.display_name as creator_name,
                   (SELECT COUNT(*) FROM group_members WHERE group_id = g.id) as member_count
            FROM groups g
            JOIN users u ON g.created_by = u.id
            WHERE g.is_private = false
            ORDER BY g.created_at DESC
            LIMIT %s
        """
        return self.execute_query(query, (limit,), fetch=True) or []
    
    def add_user_to_group(self, group_id: str, user_id: str, role: str = 'member') -> bool:
        """Add user to group"""
        query = """
            INSERT INTO group_members (group_id, user_id, role)
            VALUES (%s, %s, %s)
            ON CONFLICT (group_id, user_id) DO NOTHING
        """
        try:
            self.execute_query(query, (group_id, user_id, role))
            logger.info(f"User {user_id} added to group {group_id} as {role}")
            return True
        except Exception as e:
            logger.error(f"Failed to add user to group: {e}")
            return False
    
    def remove_user_from_group(self, group_id: str, user_id: str) -> bool:
        """Remove user from group"""
        query = "DELETE FROM group_members WHERE group_id = %s AND user_id = %s"
        try:
            self.execute_query(query, (group_id, user_id))
            logger.info(f"User {user_id} removed from group {group_id}")
            return True
        except Exception as e:
            logger.error(f"Failed to remove user from group: {e}")
            return False
    
    def get_group_members(self, group_id: str) -> List[Dict]:
        """Get all members of a group"""
        query = """
            SELECT u.id, u.username, u.display_name, u.email,
                   gm.role, gm.joined_at
            FROM group_members gm
            JOIN users u ON gm.user_id = u.id
            WHERE gm.group_id = %s AND u.is_active = true
            ORDER BY gm.joined_at
        """
        return self.execute_query(query, (group_id,), fetch=True) or []
    
    def is_user_in_group(self, user_id: str, group_id: str) -> bool:
        """Check if user is member of group"""
        query = "SELECT 1 FROM group_members WHERE user_id = %s AND group_id = %s"
        result = self.execute_query(query, (user_id, group_id), fetch=True)
        return bool(result)
    
    # Message Management Methods
    def save_message(self, group_id: str, user_id: str, content: str, message_type: str = 'text', metadata: Dict = None) -> Optional[str]:
        """Save a message"""
        query = """
            INSERT INTO messages (group_id, user_id, content, message_type, metadata)
            VALUES (%s, %s, %s, %s, %s)
            RETURNING id
        """
        metadata_json = json.dumps(metadata or {})
        try:
            result = self.execute_query(query, (group_id, user_id, content, message_type, metadata_json), fetch=True)
            if result:
                message_id = str(result[0]['id'])
                logger.debug(f"Message saved: {message_id}")
                return message_id
        except Exception as e:
            logger.error(f"Failed to save message: {e}")
        return None
    
    def get_messages(self, group_id: str, limit: int = 50, offset: int = 0) -> List[Dict]:
        """Get messages for a group"""
        query = """
            SELECT m.id, m.content, m.message_type, m.metadata, m.created_at,
                   u.username, u.display_name
            FROM messages m
            JOIN users u ON m.user_id = u.id
            WHERE m.group_id = %s
            ORDER BY m.created_at DESC
            LIMIT %s OFFSET %s
        """
        messages = self.execute_query(query, (group_id, limit, offset), fetch=True) or []
        # Parse metadata JSON
        for msg in messages:
            if msg['metadata']:
                try:
                    msg['metadata'] = json.loads(msg['metadata'])
                except:
                    msg['metadata'] = {}
        return list(reversed(messages))  # Return in chronological order
    
    def get_recent_messages(self, group_id: str, since: datetime, limit: int = 100) -> List[Dict]:
        """Get recent messages since a specific time"""
        query = """
            SELECT m.id, m.content, m.message_type, m.metadata, m.created_at,
                   u.username, u.display_name
            FROM messages m
            JOIN users u ON m.user_id = u.id
            WHERE m.group_id = %s AND m.created_at > %s
            ORDER BY m.created_at
            LIMIT %s
        """
        messages = self.execute_query(query, (group_id, since, limit), fetch=True) or []
        # Parse metadata JSON
        for msg in messages:
            if msg['metadata']:
                try:
                    msg['metadata'] = json.loads(msg['metadata'])
                except:
                    msg['metadata'] = {}
        return messages
    
    def delete_message(self, message_id: str, user_id: str) -> bool:
        """Delete a message (only by the sender)"""
        query = "DELETE FROM messages WHERE id = %s AND user_id = %s"
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(query, (message_id, user_id))
                    if cursor.rowcount > 0:
                        conn.commit()
                        logger.info(f"Message deleted: {message_id}")
                        return True
                    else:
                        logger.warning(f"Message not found or unauthorized: {message_id}")
                        return False
        except Exception as e:
            logger.error(f"Failed to delete message: {e}")
            return False
    
    # Utility Methods
    def get_user_stats(self, user_id: str) -> Dict:
        """Get user statistics"""
        query = """
            SELECT 
                (SELECT COUNT(*) FROM group_members WHERE user_id = %s) as groups_joined,
                (SELECT COUNT(*) FROM messages WHERE user_id = %s) as messages_sent,
                (SELECT COUNT(*) FROM groups WHERE created_by = %s) as groups_created
        """
        result = self.execute_query(query, (user_id, user_id, user_id), fetch=True)
        return result[0] if result else {'groups_joined': 0, 'messages_sent': 0, 'groups_created': 0}
    
    def search_groups(self, query: str, limit: int = 20) -> List[Dict]:
        """Search groups by name or description"""
        search_query = """
            SELECT g.*, u.display_name as creator_name,
                   (SELECT COUNT(*) FROM group_members WHERE group_id = g.id) as member_count
            FROM groups g
            JOIN users u ON g.created_by = u.id
            WHERE (g.name ILIKE %s OR g.description ILIKE %s) AND g.is_private = false
            ORDER BY g.name
            LIMIT %s
        """
        search_term = f"%{query}%"
        return self.execute_query(search_query, (search_term, search_term, limit), fetch=True) or []
    
    def close(self):
        """Close database connection pool"""
        if self.connection_pool:
            self.connection_pool.closeall()
            logger.info("Database connection pool closed")


# Example usage and testing
if __name__ == "__main__":
    # Initialize database
    db = PostgresChatDatabase()
    
    try:
        # Test database connection
        with db.get_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT 1")
                print("Database connection successful!")
        
        # Test some operations
        print("\n--- Testing Database Operations ---")
        
        # Get sample user
        user = db.get_user_by_username('alice')
        if user:
            print(f"Found user: {user['display_name']} ({user['username']})")
            
            # Get user's groups
            groups = db.get_groups_for_user(user['id'])
            print(f"User's groups: {[g['name'] for g in groups]}")
            
            # Get messages from first group
            if groups:
                messages = db.get_messages(groups[0]['id'], limit=5)
                print(f"Recent messages in {groups[0]['name']}: {len(messages)}")
                for msg in messages:
                    print(f"  {msg['display_name']}: {msg['content']}")
        
        # Get public groups
        public_groups = db.get_public_groups(limit=5)
        print(f"\nPublic groups: {[g['name'] for g in public_groups]}")
        
    except Exception as e:
        print(f"Database test failed: {e}")
    finally:
        db.close()
