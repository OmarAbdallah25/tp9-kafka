const { Pool } = require('pg');

const pool = new Pool({
  host:     'localhost',
  port:     5432,
  user:     'postgres',
  password: 'azerty2001',
  database: 'tpkafka',
});

pool.connect()
  .then(client => {
    console.log('Connecte a PostgreSQL avec succes');
    client.release();
  })
  .catch(err => console.error('Erreur connexion PostgreSQL:', err.message));

module.exports = pool;