import express from 'express';
import healthRoutes from './routes/health.routes';
import kafkaRoutes from './routes/kafka.routes';
import path from 'path';

const app = express();
const port = process.env.PORT || 3000;

app.use(express.json());

app.use(express.static(path.join(__dirname, 'public')));

app.use('/health', healthRoutes);
app.use('/monitor', kafkaRoutes);
app.listen(port, () => {
  console.log(`Server running on port ${port}`);
});
