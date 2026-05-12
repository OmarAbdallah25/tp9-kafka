const express = require('express');
const pool = require('./db');


const app = express();
app.use(express.json());

// GET /messages — 50 derniers messages
app.get('/messages', async (req, res) => {
  try {
    const result = await pool.query(
      'SELECT * FROM kafka_messages ORDER BY created_at DESC LIMIT 50'
    );
    res.json(result.rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// GET /messages/:id — un message par ID
app.get('/messages/:id', async (req, res) => {
  try {
    const result = await pool.query(
      'SELECT * FROM kafka_messages WHERE id = $1',
      [req.params.id]
    );
    if (result.rows.length === 0) {
      return res.status(404).json({ error: 'Message non trouve' });
    }
    res.json(result.rows[0]);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// GET /messages/topic/:topic — filtrer par topic
app.get('/messages/topic/:topic', async (req, res) => {
  try {
    const result = await pool.query(
      'SELECT * FROM kafka_messages WHERE topic = $1 ORDER BY created_at DESC LIMIT 50',
      [req.params.topic]
    );
    res.json(result.rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// GET /stats — statistiques globales
app.get('/stats', async (req, res) => {
  try {
    const result = await pool.query(
      `SELECT 
         COUNT(*)                    AS total,
         MIN(created_at)             AS premier_message,
         MAX(created_at)             AS dernier_message,
         COUNT(DISTINCT partition)   AS partitions_utilisees
       FROM kafka_messages`
    );
    res.json(result.rows[0]);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

const port = process.env.PORT || 4000;
app.listen(port, () => {
  console.log(`API REST sur http://localhost:${port}`);
  console.log(`Routes disponibles:`);
  console.log(`  GET http://localhost:${port}/messages`);
  console.log(`  GET http://localhost:${port}/messages/:id`);
  console.log(`  GET http://localhost:${port}/messages/topic/test-topic`);
  console.log(`  GET http://localhost:${port}/stats`);
});