-- PostgreSQL Chat Application Database Schema
-- This script initializes the database with tables, indexes, and sample data

-- Enable UUID extension
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Create users table
CREATE TABLE IF NOT EXISTS users (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    username VARCHAR(50) UNIQUE NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    display_name VARCHAR(100) NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    is_active BOOLEAN DEFAULT true,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create groups table
CREATE TABLE IF NOT EXISTS groups (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name VARCHAR(100) NOT NULL,
    description TEXT,
    created_by UUID NOT NULL,
    is_private BOOLEAN DEFAULT false,
    max_members INTEGER DEFAULT 100,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (created_by) REFERENCES users(id) ON DELETE CASCADE
);

-- Create group_members table
CREATE TABLE IF NOT EXISTS group_members (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    group_id UUID NOT NULL,
    user_id UUID NOT NULL,
    role VARCHAR(20) DEFAULT 'member', -- 'admin', 'moderator', 'member'
    joined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (group_id) REFERENCES groups(id) ON DELETE CASCADE,
    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
    UNIQUE(group_id, user_id)
);

-- Create messages table
CREATE TABLE IF NOT EXISTS messages (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    group_id UUID NOT NULL,
    user_id UUID NOT NULL,
    content TEXT NOT NULL,
    message_type VARCHAR(20) DEFAULT 'text', -- 'text', 'image', 'file', 'system'
    metadata JSONB DEFAULT '{}',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (group_id) REFERENCES groups(id) ON DELETE CASCADE,
    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
);

-- Create indexes for better performance
CREATE INDEX IF NOT EXISTS idx_users_username ON users(username);
CREATE INDEX IF NOT EXISTS idx_users_email ON users(email);
CREATE INDEX IF NOT EXISTS idx_groups_created_by ON groups(created_by);
CREATE INDEX IF NOT EXISTS idx_group_members_group_id ON group_members(group_id);
CREATE INDEX IF NOT EXISTS idx_group_members_user_id ON group_members(user_id);
CREATE INDEX IF NOT EXISTS idx_messages_group_id ON messages(group_id);
CREATE INDEX IF NOT EXISTS idx_messages_user_id ON messages(user_id);
CREATE INDEX IF NOT EXISTS idx_messages_created_at ON messages(created_at);

-- Create triggers to update updated_at columns
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ language 'plpgsql';

CREATE TRIGGER update_users_updated_at BEFORE UPDATE ON users
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_groups_updated_at BEFORE UPDATE ON groups
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_messages_updated_at BEFORE UPDATE ON messages
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Insert sample data
INSERT INTO users (username, email, display_name, password_hash) VALUES
    ('alice', 'alice@example.com', 'Alice Smith', '$2b$12$LQv3c1yqBWVHxkd0LHAkCOYz6TtxMQJqhN8/LewdhJVz6X3/h1UvO'), -- password: alice123
    ('bob', 'bob@example.com', 'Bob Johnson', '$2b$12$LQv3c1yqBWVHxkd0LHAkCOYz6TtxMQJqhN8/LewdhJVz6X3/h1UvO'), -- password: bob123
    ('charlie', 'charlie@example.com', 'Charlie Brown', '$2b$12$LQv3c1yqBWVHxkd0LHAkCOYz6TtxMQJqhN8/LewdhJVz6X3/h1UvO') -- password: charlie123
ON CONFLICT (username) DO NOTHING;

-- Insert sample groups
INSERT INTO groups (name, description, created_by) VALUES
    ('General Chat', 'Main discussion room for everyone', (SELECT id FROM users WHERE username = 'alice')),
    ('Tech Talk', 'Technology and programming discussions', (SELECT id FROM users WHERE username = 'bob')),
    ('Random', 'Off-topic conversations and fun stuff', (SELECT id FROM users WHERE username = 'charlie'))
ON CONFLICT DO NOTHING;

-- Add users to groups
INSERT INTO group_members (group_id, user_id, role) VALUES
    -- Alice as admin of General Chat
    ((SELECT id FROM groups WHERE name = 'General Chat'), (SELECT id FROM users WHERE username = 'alice'), 'admin'),
    -- Bob as admin of Tech Talk
    ((SELECT id FROM groups WHERE name = 'Tech Talk'), (SELECT id FROM users WHERE username = 'bob'), 'admin'),
    -- Charlie as admin of Random
    ((SELECT id FROM groups WHERE name = 'Random'), (SELECT id FROM users WHERE username = 'charlie'), 'admin'),
    -- Cross-memberships
    ((SELECT id FROM groups WHERE name = 'General Chat'), (SELECT id FROM users WHERE username = 'bob'), 'member'),
    ((SELECT id FROM groups WHERE name = 'General Chat'), (SELECT id FROM users WHERE username = 'charlie'), 'member'),
    ((SELECT id FROM groups WHERE name = 'Tech Talk'), (SELECT id FROM users WHERE username = 'alice'), 'member'),
    ((SELECT id FROM groups WHERE name = 'Random'), (SELECT id FROM users WHERE username = 'alice'), 'member'),
    ((SELECT id FROM groups WHERE name = 'Random'), (SELECT id FROM users WHERE username = 'bob'), 'member')
ON CONFLICT (group_id, user_id) DO NOTHING;

-- Insert sample messages
INSERT INTO messages (group_id, user_id, content, message_type) VALUES
    ((SELECT id FROM groups WHERE name = 'General Chat'), (SELECT id FROM users WHERE username = 'alice'), 'Welcome to the chat app!', 'text'),
    ((SELECT id FROM groups WHERE name = 'General Chat'), (SELECT id FROM users WHERE username = 'bob'), 'Thanks for setting this up Alice!', 'text'),
    ((SELECT id FROM groups WHERE name = 'Tech Talk'), (SELECT id FROM users WHERE username = 'bob'), 'Let''s discuss the latest in tech!', 'text'),
    ((SELECT id FROM groups WHERE name = 'Random'), (SELECT id FROM users WHERE username = 'charlie'), 'Anyone want to share memes?', 'text');

-- Create a view for easier message querying with user and group info
CREATE OR REPLACE VIEW message_details AS
SELECT 
    m.id,
    m.content,
    m.message_type,
    m.metadata,
    m.created_at,
    m.updated_at,
    u.username,
    u.display_name,
    g.name as group_name,
    m.group_id,
    m.user_id
FROM messages m
JOIN users u ON m.user_id = u.id
JOIN groups g ON m.group_id = g.id
ORDER BY m.created_at;

-- Create a view for group members with user details
CREATE OR REPLACE VIEW group_member_details AS
SELECT 
    gm.group_id,
    gm.user_id,
    gm.role,
    gm.joined_at,
    u.username,
    u.display_name,
    u.email,
    g.name as group_name
FROM group_members gm
JOIN users u ON gm.user_id = u.id
JOIN groups g ON gm.group_id = g.id;

-- Grant necessary permissions
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO chatuser;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO chatuser;
GRANT ALL PRIVILEGES ON ALL FUNCTIONS IN SCHEMA public TO chatuser;

-- Display initial data
SELECT 'Database initialized successfully!' as status;
SELECT 'Users created:' as info, count(*) as count FROM users;
SELECT 'Groups created:' as info, count(*) as count FROM groups;
SELECT 'Messages created:' as info, count(*) as count FROM messages;
