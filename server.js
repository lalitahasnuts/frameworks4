const express = require('express');
const { v4: uuidv4 } = require('uuid');
const app = express();
app.use(express.json());

// --- ХРАНИЛИЩЕ В ПАМЯТИ (In-Memory DB) ---
const processes = {}; // Состояние процесса: { status, correlationId }
const idempotencyKeys = {}; // Ключи идемпотентности: { key: result }
const metrics = {
   successfulTransitions: 0,
   failedTransitions: 0,
   idempotencyHits: 0,
   compensations: 0,
   latencies: []
};

// --- КОНСТАНТЫ СОСТОЯНИЙ ---
const States = {
   NEW: 'Новый',
   ACCEPTED: 'ЗаявкаПринята',
   RESERVED: 'РесурсЗабронирован',
   GRANTED: 'ДоступВыдан',
   COMPLETED: 'Завершён',
   COMPENSATION_DONE: 'КомпенсацияВыполнена',
   ERROR: 'Ошибка'
};

// --- ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ ---
const log = (correlationId, message, data = {}) => {
   console.log(JSON.stringify({
      timestamp: new Date().toISOString(),
      correlationId,
      message,
      ...data
   }));
};

// Имитация задержки и возможного сбоя
const simulateWork = async (stepName) => {
   const start = Date.now();
   await new Promise(resolve => setTimeout(resolve, Math.random() * 100)); // Задержка 0-100мс
   
   // Эмуляция случайного сбоя на шаге "ВыдатьДоступ" (как на схеме)
   if (stepName === 'ВыдатьДоступ' && Math.random() < 0.3) {
      throw new Error('Сбой при выдаче доступа');
   }
   
   metrics.latencies.push(Date.now() - start);
};

// --- ОСНОВНОЙ ОБРАБОТЧИК ---
app.post('/process', async (req, res) => {
   const { processKey, idempotencyKey, action } = req.body;
   const correlationId = req.headers['x-correlation-id'] || uuidv4();

   // 1. Проверка идемпотентности
   if (idempotencyKeys[idempotencyKey]) {
      metrics.idempotencyHits++;
      log(correlationId, 'Повторное событие (Idempotency hit)', { idempotencyKey });
      return res.status(200).json(idempotencyKeys[idempotencyKey]);
   }

   // 2. Инициализация или получение процесса
   if (!processes[processKey]) {
      processes[processKey] = { status: States.NEW };
   }
   const process = processes[processKey];
   const oldStatus = process.status;

   log(correlationId, 'Начало обработки перехода', { processKey, action, currentStatus: oldStatus });

   try {
      let newStatus = oldStatus;

      // 3. Машина состояний (Transitions)
      switch (action) {
         case 'ПринятьЗаявку':
            if (oldStatus === States.NEW) newStatus = States.ACCEPTED;
            break;
         case 'Забронировать':
            if (oldStatus === States.ACCEPTED) newStatus = States.RESERVED;
            break;
         case 'ВыдатьДоступ':
            if (oldStatus === States.RESERVED) {
               try {
                  await simulateWork('ВыдатьДоступ');
                  newStatus = States.GRANTED;
               } 
               catch (err) {
                  // КАСКАДНЫЙ СБОЙ И КОМПЕНСАЦИЯ
                  log(correlationId, 'Сбой на шаге ВыдатьДоступ. Запуск компенсации...', { error: err.message });
                  metrics.compensations++;
                  // Компенсация: отмена бронирования
                  newStatus = States.COMPENSATION_DONE;
                  log(correlationId, 'Журнал компенсации: Бронь отменена');
               }
            }
            break;
         case 'Завершить':
            if (oldStatus === States.GRANTED) newStatus = States.COMPLETED;
            break;
         default:
            throw new Error('Неизвестное действие');
      }

      // Если состояние не изменилось и это не ошибка - значит невалидный переход
      if (newStatus === oldStatus && action !== 'Сбой') {
         log(correlationId, 'Некорректный переход');
      }

      process.status = newStatus;
      metrics.successfulTransitions++;

      const responseData = { processKey, status: process.status, correlationId };
      
      // Сохраняем результат для идемпотентности
      idempotencyKeys[idempotencyKey] = responseData;

      log(correlationId, 'Журнал перехода', { from: oldStatus, to: newStatus });
      return res.json(responseData);

   } catch (error) {
      metrics.failedTransitions++;
      process.status = States.ERROR;
      log(correlationId, 'Критическая ошибка процесса', { error: error.message });
      res.status(500).json({ error: 'Internal Server Error', correlationId });
   }
});

// --- HEALTH CHECKS ---
app.get('/health/live', (req, res) => res.status(200).send('OK'));
app.get('/health/ready', (req, res) => {
   // Пример деградации: если слишком много ошибок, сервис "не готов"
   if (metrics.failedTransitions > 50) return res.status(503).send('Service Degraded');
   res.status(200).send('Ready');
});

// --- METRICS ---
app.get('/metrics', (req, res) => {
   const avgLatency = metrics.latencies.length 
      ? (metrics.latencies.reduce((a, b) => a + b, 0) / metrics.latencies.length).toFixed(2) 
      : 0;
   res.json({
      ...metrics,
      averageLatencyMs: avgLatency,
      activeProcesses: Object.keys(processes).length
   });
});

const PORT = 3000;
app.listen(PORT, () => {
   console.log(`Служба запущена на порту ${PORT}`);
});