import 'dotenv/config';
import { type BaseAdapter } from '@bull-board/api/dist/src/queueAdapters/base'
import {
  BullAdapter,
  BullMQAdapter,
  createBullBoard,
  ExpressAdapter
} from '@bull-board/express'
import styles from 'ansis'
import bodyParser from 'body-parser'
import Queue3 from 'bull'
import { type ConnectionOptions, Queue as QueueMQ } from 'bullmq'
import { ensureLoggedIn } from 'connect-ensure-login'
import express, {
  type NextFunction,
  type Request,
  type Response
} from 'express'
import session from 'express-session'
import IORedis from 'ioredis'
import morgan from 'morgan'
import passport from 'passport'
import { Strategy } from 'passport-local'
import path from 'path'
import { handleBasePath, handleRoutePath } from './utils/base-path/base-path'

const environments = {
  port: parseInt(process.env.PORT ?? '4000', 10),
  redisPort: parseInt(process.env.REDIS_PORT ?? '6379', 10),
  queuePrefix: process.env.QUEUE_PREFIX ?? '',
  redisHost: process.env.REDIS_HOST ?? 'localhost',
  redisUsername: process.env.REDIS_USERNAME,
  redisPassword: process.env.REDIS_PASSWORD,
  basePath: process.env.BASE_PATH || '/',

  // auth
  authRequire: process.env.AUTH_REQUIRE === 'true',
  authLogin: process.env.AUTH_LOGIN || 'bull',
  authPassword: process.env.AUTH_PASSWORD || 'board'
}

const redisOptions: ConnectionOptions = {
  host: environments.redisHost,
  port: environments.redisPort,
  username: environments.redisUsername,
  password: environments.redisPassword
}

const createRedisClient = (): IORedis => {
  return new IORedis({
    host: environments.redisHost,
    port: environments.redisPort,
    username: environments.redisUsername,
    password: environments.redisPassword,
    retryStrategy: () => null, // Disable auto-retry for connection testing
    maxRetriesPerRequest: 1
  })
}

const testRedisConnection = async (redis: IORedis): Promise<void> => {
  try {
    await redis.ping()
  } catch (error) {
    throw new Error(`Redis connection failed: ${error instanceof Error ? error.message : String(error)}`)
  }
}

const createQueue3 = (name: string, prefix?: string): Queue3.Queue<any> =>
  new Queue3(name, {
    redis: redisOptions,
    prefix: prefix || undefined
  })

const createQueueMQ = (name: string, prefix?: string): QueueMQ<any, any, string> =>
  new QueueMQ(name, {
    connection: redisOptions,
    prefix: prefix || undefined
  })

const discoverQueues = async (): Promise<{ queues: string[], discoveredPrefix?: string }> => {
  const redis = createRedisClient()
  const queueNames = new Set<string>()
  const queueSuffixes = ['meta', 'id', 'active', 'waiting', 'completed', 'failed', 'delayed', 'paused']
  let discoveredPrefix: string | undefined = undefined

  try {
    // Test connection first
    await testRedisConnection(redis)

    // Determine prefix to use
    let prefix = ''
    const hasExplicitPrefix = environments.queuePrefix && environments.queuePrefix.length > 0

    if (hasExplicitPrefix) {
      // Use the explicitly provided prefix
      prefix = `${environments.queuePrefix}:`
    } else {
      // Auto-discover prefix by trying common patterns
      const commonPrefixes = ['bull:', 'bullmq:', '']

      for (const testPrefix of commonPrefixes) {
        const pattern = testPrefix ? `${testPrefix}*:*` : '*:*'
        let cursor = '0'
        let foundValidQueue = false

        do {
          const [nextCursor, keys] = await redis.scan(
            cursor,
            'MATCH',
            pattern,
            'COUNT',
            100
          )
          cursor = nextCursor

          // If we find keys matching this pattern, check if they're valid queue keys
          for (const key of keys) {
            let keyToParse = key
            if (testPrefix && key.startsWith(testPrefix)) {
              keyToParse = key.substring(testPrefix.length)
            }

            const parts = keyToParse.split(':')
            if (parts.length >= 2) {
              const suffix = parts[1]
              if (queueSuffixes.includes(suffix)) {
                prefix = testPrefix
                // Store the prefix without colon for Bull/BullMQ (they expect 'bull', not 'bull:')
                discoveredPrefix = testPrefix ? testPrefix.slice(0, -1) : undefined
                foundValidQueue = true
                break
              }
            }
          }

          if (foundValidQueue) break
        } while (cursor !== '0')

        if (foundValidQueue) break
      }
    }

    // Now scan with the discovered or provided prefix
    const pattern = prefix ? `${prefix}*:*` : '*:*'
    let cursor = '0'

    do {
      const [nextCursor, keys] = await redis.scan(
        cursor,
        'MATCH',
        pattern,
        'COUNT',
        1000
      )
      cursor = nextCursor

      for (const key of keys) {
        // Extract queue name from key pattern: {prefix}:{queueName}:{suffix}
        let keyToParse = key

        // Remove prefix if it exists
        if (prefix && key.startsWith(prefix)) {
          keyToParse = key.substring(prefix.length)
        }

        const parts = keyToParse.split(':')

        // Key should have format: queueName:suffix
        if (parts.length >= 2) {
          const queueName = parts[0]
          const suffix = parts[1]

          // Bull/BullMQ queues have specific suffixes
          if (queueSuffixes.includes(suffix)) {
            queueNames.add(queueName)
          }
        }
      }
    } while (cursor !== '0')

    await redis.quit()
  } catch (error) {
    await redis.quit()
    throw error
  }

  return {
    queues: Array.from(queueNames).sort(),
    discoveredPrefix
  }
}

const authMiddleware =
  () => (req: Request, _res: Response, next: NextFunction) => {
    if (!environments.authRequire || req.path.endsWith('/health')) {
      next()
      return
    }

    ensureLoggedIn({
      redirectTo: handleRoutePath('/login', environments.basePath)
    })(req, _res, next)
  }

const run = async (): Promise<void> => {
  console.log(styles.yellow('Starting Bull Board with: \n'))

  console.log('Redis')
  console.log(`- redis://${environments.redisHost}:${environments.redisPort}`)
  console.log(`- username: ${environments.redisUsername}`)
  console.log(
    `- password: ${environments.redisPassword ? '******' : '<empty>'}`
  )

  console.log('Configs')
  console.log(`- Auth required?: ${String(environments.authRequire)}`)
  console.log(`- API Base Path: ${environments.basePath}`)
  console.log(`- Prefix: ${environments.queuePrefix || '<auto-detect>'}`)

  // Test Redis connection before proceeding
  console.log('\nTesting Redis connection...')
  const testRedis = createRedisClient()
  try {
    await testRedisConnection(testRedis)
    console.log(styles.green('✓ Redis connection successful'))
    await testRedis.quit()
  } catch (error) {
    await testRedis.quit()
    console.error(styles.red('✗ Redis connection failed:'), error)
    throw new Error(
      `Cannot connect to Redis at ${environments.redisHost}:${environments.redisPort}. Please check your Redis configuration.`
    )
  }

  let queuesList: string[]
  let effectivePrefix: string | undefined = environments.queuePrefix || undefined

  console.log('\nDiscovering queues from Redis...')
  try {
    const discoveryResult = await discoverQueues()
    queuesList = discoveryResult.queues

    // Use discovered prefix if one was found and no prefix was explicitly set
    if (discoveryResult.discoveredPrefix !== undefined && !environments.queuePrefix) {
      effectivePrefix = discoveryResult.discoveredPrefix
      console.log(`✓ Auto-discovered prefix: ${effectivePrefix}`)
    } else if (environments.queuePrefix) {
      console.log(`✓ Using provided prefix: ${environments.queuePrefix}`)
    } else {
      console.log(`✓ No prefix detected (queues without prefix)`)
    }

    if (queuesList.length === 0) {
      console.log(styles.yellow('⚠ Warning: No queues found in Redis. The dashboard will start but no queues will be displayed.'))
      console.log(styles.yellow('  Make sure queues exist in Redis with the correct prefix configuration.'))
    } else {
      console.log(`✓ Discovered ${queuesList.length} queue(s): ${queuesList.join(', ')}`)
    }
  } catch (error) {
    console.error(styles.red('✗ Failed to discover queues:'), error)
    throw new Error(
      'Queue discovery failed. Ensure Redis is accessible and contains queue keys.'
    )
  }

  console.log('')

  const app = express()

  const queueBullList: Array<Queue3.Queue<any>> = []
  const queueBullMqList: Array<QueueMQ<any, any, string>> = []

  for (const queueName of queuesList) {
    console.log(`Creating processor to queue: "${queueName}"`)

    const queueBull = createQueue3(queueName, effectivePrefix)
    const queueBullMq = createQueueMQ(queueName, effectivePrefix)

    queueBullList.push(queueBull)
    queueBullMqList.push(queueBullMq)
  }

  app.use('/add', (req, res) => {
    const opts = req.query.opts || ({} as any)

    if (opts.delay) {
      opts.delay = +opts.delay * 1000 // delay must be a number
    }

    const exampleBull = createQueue3('ExampleBull')
    const exampleBullMq = createQueueMQ('ExampleBullMQ')

    exampleBull.add({ title: req.query.title }, opts)
    exampleBullMq.add('Add', { title: req.query.title }, opts)

    queueBullList.forEach(async (queue) => {
      await queue.add({ title: req.query.title }, opts)
    })
    queueBullMqList.forEach(async (queue) => {
      await queue.add('Add', { title: req.query.title }, opts)
    })

    res.json({
      ok: true
    })
  })

  const basePath = handleBasePath(environments.basePath)
  console.log(`Base path: ${basePath}`)

  const serverAdapter: any = new ExpressAdapter()
  serverAdapter.setBasePath(basePath)

  const adaptersList: BaseAdapter[] = []

  queueBullList.forEach((queue) => adaptersList.push(new BullAdapter(queue)))
  queueBullMqList.forEach((queue) =>
    adaptersList.push(new BullMQAdapter(queue))
  )

  createBullBoard({ queues: adaptersList, serverAdapter })

  console.log('')
  console.log('Mapped Queues')
  console.log('Bull adapter:')
  console.log(`${queueBullList.map((queue) => `- ${queue.name}`).join('\n')}`)
  console.log('BullMq adapters:')
  console.log(`${queueBullMqList.map((queue) => `- ${queue.name}`).join('\n')}`)
  console.log('')

  if (environments.authRequire) {
    passport.use(
      new Strategy(function (username, password, cb) {
        if (
          username === environments.authLogin &&
          password === environments.authPassword
        ) {
          cb(null, { user: environments.authLogin })
          return
        }

        cb(null, false)
      })
    )

    passport.serializeUser(function (user: Express.User, done) {
      done(null, user)
    })

    passport.deserializeUser(function (user: Express.User, done) {
      done(null, user)
    })

    // Configure view engine to render EJS templates.
    app.set('views', path.resolve(__dirname, './views'))
    app.set('view engine', 'ejs')

    app.use(
      session({ secret: 'keyboard cat', saveUninitialized: true, resave: true })
    )
    app.use(passport.initialize({}))
    app.use(passport.session())

    app.use(bodyParser.urlencoded({ extended: false }))

    app.get(handleRoutePath('/login', environments.basePath), (req, res) => {
      res.render('login', { invalid: req.query.invalid === 'true' })
    })

    app.post(
      handleRoutePath('/login', environments.basePath),
      passport.authenticate('local', {
        failureRedirect: `${handleRoutePath(
          '/login',
          environments.basePath
        )}?invalid=true`
      }),
      (_req, res) => {
        res.redirect(handleBasePath(environments.basePath))
      }
    )
  }

  app.use(
    handleBasePath(environments.basePath),
    morgan('short'),
    authMiddleware(),
    serverAdapter.getRouter()
  )

  app.use('/health', (_req, res) => {
    res.send({ status: 'healthy' })
  })

  app.listen(environments.port, () => {
    console.log(`Running on ${environments.port}...`)
    console.log(`For the UI, open http://localhost:${environments.port}`)
  })
}

run().catch((e) => {
  console.error(e)
})
