use std::sync::Arc;

use diesel::{
    Connection as _, ExpressionMethods as _, Insertable, OptionalExtension as _, PgConnection,
    SelectableHelper as _,
    deserialize::QueryableByName,
    insertable::CanInsertInSingleQuery,
    pg::Pg,
    query_builder::{QueryFragment, QueryId},
    query_dsl::QueryDsl as _,
    sql_query,
    sql_types::{self, Array, Text},
    upsert::excluded,
};
use diesel_async::{
    AsyncConnection as _, AsyncPgConnection, RunQueryDsl as _,
    pooled_connection::{
        AsyncDieselConnectionManager,
        deadpool::{Object, Pool},
    },
};
use diesel_migrations::MigrationHarness as _;
use itertools::Itertools;
use tokio::sync::{Notify, RwLock};
use tokio_postgres::{Client, NoTls};
use tokio_stream::StreamExt as _;
use uuid::Uuid;

use crate::{
    db::{self, models::NewJobAttribute},
    error::SubmitterError,
    models,
    schema::{
        builder, concluded_eval_job, eval_job, job_attribute, job_output, pending_eval_job,
        picked_eval_job,
    },
};

pub const MIGRATIONS: diesel_migrations::EmbeddedMigrations =
    diesel_migrations::embed_migrations!("migrations");

#[derive(Clone)]
pub struct DBConnector {
    pg_pool: Pool<AsyncPgConnection>,
    pub pg_client: Arc<RwLock<Client>>,
    database_url: String,
}

pub async fn insert_builders<I>(
    conn: &mut Object<AsyncPgConnection>,
    builders: I,
) -> Result<(), SubmitterError>
where
    I: IntoIterator<Item = models::Builder>,
{
    let builders = builders
        .into_iter()
        .map(Into::<db::models::Builder>::into)
        .collect::<Vec<_>>();
    diesel::insert_into(builder::dsl::builder)
        .values(&builders)
        .on_conflict(builder::dsl::id)
        .do_update()
        .set((
            builder::dsl::system.eq(excluded(builder::dsl::system)),
            builder::dsl::smt_core_count.eq(excluded(builder::dsl::smt_core_count)),
            builder::dsl::total_memory.eq(excluded(builder::dsl::total_memory)),
            builder::dsl::active.eq(excluded(builder::dsl::active)),
            builder::dsl::store_uri.eq(excluded(builder::dsl::store_uri)),
        ))
        .execute(conn)
        .await
        .expect("Failed to insert row");

    Ok(())
}

pub async fn set_builder_active(
    conn: &mut Object<AsyncPgConnection>,
    uuid: Uuid,
    active: bool,
) -> Result<(), SubmitterError> {
    assert_eq!(
        1,
        diesel::update(builder::dsl::builder.filter(builder::dsl::id.eq(uuid)))
            .set(builder::dsl::active.eq(active))
            .execute(conn)
            .await
            .map_err(Into::<SubmitterError>::into)?
    );

    Ok(())
}

pub async fn get_job(
    conn: &mut Object<AsyncPgConnection>,
    uuid: Uuid,
) -> Result<Option<models::Job>, SubmitterError> {
    eval_job::dsl::eval_job
        .filter(eval_job::dsl::id.eq(uuid))
        .select(db::models::EvalJob::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(Into::into)
        .and_then(|eval_job| {
            eval_job
                .map(TryInto::try_into)
                .transpose()
                .map_err(Into::into)
        })
}

pub enum GetJobsFilter<'a> {
    StatusFilter(models::JobFilter),
    UuidFilter(&'a [Uuid]),
}

pub async fn get_jobs<'a>(
    conn: &mut Object<AsyncPgConnection>,
    page_and_count: Option<(i64, i64)>,
    filter: Option<GetJobsFilter<'a>>,
) -> Result<(Vec<models::JobWithStatus>, i64), SubmitterError> {
    conn.transaction(async |conn| {
        let filter_string: Option<String> = match filter {
            None => None,
            Some(GetJobsFilter::StatusFilter(status_filter)) => match status_filter {
                models::JobFilter::Pending => {
                    Some(String::from("WHERE pending_eval_job.id IS NOT NULL"))
                }
                models::JobFilter::Picked => {
                    Some(String::from("WHERE picked_eval_job.id IS NOT NULL"))
                }
                models::JobFilter::Suceeded | models::JobFilter::Failed => {
                    log::warn!("for now no distinction between failed and succeeded job filters");
                    Some(String::from("WHERE concluded_eval_job.id IS NOT NULL"))
                }
            },
            Some(GetJobsFilter::UuidFilter(_)) => {
                Some(String::from("WHERE eval_job.id = ANY($1::uuid[])"))
            }
        };
        let mut expr = sql_query(format!(
            "
              SELECT
                eval_job.*,
                pending_eval_job.id IS NOT NULL AS pending,
                concluded_eval_job.id IS NOT NULL AS concluded,
                picked_eval_job.id IS NOT NULL AS picked,
                picked_eval_job.builder_id as picked_builder_uuid,
                concluded_eval_job.builder_id as concluded_builder_uuid
              FROM eval_job
                LEFT JOIN pending_eval_job ON eval_job.id = pending_eval_job.id
                LEFT JOIN picked_eval_job ON eval_job.id = picked_eval_job.id
                LEFT JOIN concluded_eval_job ON eval_job.id = concluded_eval_job.id
              {}
              OFFSET $1
              LIMIT $2;
            ",
            if let Some(filter_string) = filter_string {
                filter_string
            } else {
                String::from("")
            }
        ))
        .into_boxed();

        if let Some(page_and_count) = page_and_count {
            let (page, count) = page_and_count;
            expr = expr.bind::<sql_types::BigInt, _>(page * count);
            expr = expr.bind::<sql_types::BigInt, _>(count);
        }

        match filter {
            Some(GetJobsFilter::UuidFilter(uuids)) => {
                expr = expr.bind::<sql_types::Array<sql_types::Uuid>, _>(uuids);
            }
            _ => {}
        };

        let jobs = expr
            .load::<db::models::EvalJobWithStatus>(conn)
            .await?
            .into_iter()
            .map(TryInto::try_into)
            .collect::<Result<Vec<_>, _>>()?;

        Ok((jobs, 0))
    })
    .await
}

pub async fn insert_jobs<I>(
    conn: &mut Object<AsyncPgConnection>,
    jobs: I,
) -> Result<usize, SubmitterError>
where
    I: IntoIterator<Item = models::Job>,
{
    diesel::insert_into(eval_job::dsl::eval_job)
        .values(
            jobs.into_iter()
                .map(Into::<db::models::EvalJob>::into)
                .collect::<Vec<_>>(),
        )
        .execute(conn)
        .await
        .map_err(Into::into)
}

pub async fn insert_pending_jobs<I>(
    conn: &mut Object<AsyncPgConnection>,
    pending_jobs: I,
) -> Result<usize, SubmitterError>
where
    I: IntoIterator<Item = Uuid>,
{
    diesel::insert_into(pending_eval_job::dsl::pending_eval_job)
        .values(
            pending_jobs
                .into_iter()
                .map(|uuid| db::models::PendingEvalJob { id: uuid })
                .collect::<Vec<_>>(),
        )
        .execute(conn)
        .await
        .map_err(Into::into)
}

pub async fn get_pending_jobs(
    conn: &mut Object<AsyncPgConnection>,
) -> Result<Vec<models::Job>, SubmitterError> {
    eval_job::table
        .inner_join(pending_eval_job::table)
        .select(db::models::EvalJob::as_select())
        .load(conn)
        .await?
        .into_iter()
        .map(TryInto::try_into)
        .collect::<Result<Vec<_>, _>>()
        .map_err(Into::into)
}

pub async fn take_pending_job(
    conn: &mut Object<AsyncPgConnection>,
    uuid: Uuid,
) -> Result<Option<models::Job>, SubmitterError> {
    conn.transaction(async |conn| {
        let pending_job = diesel::delete(
            pending_eval_job::dsl::pending_eval_job.filter(pending_eval_job::dsl::id.eq(uuid)),
        )
        .get_result::<db::models::PendingEvalJob>(conn)
        .await
        .optional()?;

        match pending_job {
            Some(pending_job) => get_job(conn, pending_job.id).await,
            None => Ok(None),
        }
    })
    .await
}

pub async fn insert_picked_jobs<I>(
    conn: &mut Object<AsyncPgConnection>,
    picked_jobs: I,
) -> Result<usize, SubmitterError>
where
    I: IntoIterator<Item = models::PickedJob>,
{
    diesel::insert_into(picked_eval_job::dsl::picked_eval_job)
        .values(
            picked_jobs
                .into_iter()
                .map(|picked_job| Into::<db::models::PickedEvalJob>::into(picked_job))
                .collect::<Vec<_>>(),
        )
        .execute(conn)
        .await
        .map_err(Into::into)
}

pub async fn get_picked_job(
    conn: &mut Object<AsyncPgConnection>,
    uuid: Uuid,
) -> Result<Option<models::PickedJob>, SubmitterError> {
    picked_eval_job::dsl::picked_eval_job
        .filter(picked_eval_job::dsl::id.eq(uuid))
        .select(db::models::PickedEvalJob::as_select())
        .first(conn)
        .await
        .optional()
        .map(|picked_job| picked_job.map(Into::into))
        .map_err(Into::into)
}

pub async fn take_picked_job(
    conn: &mut Object<AsyncPgConnection>,
    uuid: Uuid,
) -> Result<Option<models::PickedJob>, SubmitterError> {
    diesel::delete(picked_eval_job::dsl::picked_eval_job.filter(picked_eval_job::dsl::id.eq(uuid)))
        .get_result::<db::models::PickedEvalJob>(conn)
        .await
        .optional()
        .map(|picked_job| picked_job.map(Into::into))
        .map_err(Into::into)
}

pub async fn get_concluded_job(
    conn: &mut Object<AsyncPgConnection>,
    uuid: Uuid,
) -> Result<Option<models::ConcludedJob>, SubmitterError> {
    concluded_eval_job::dsl::concluded_eval_job
        .filter(concluded_eval_job::dsl::id.eq(uuid))
        .select(db::models::ConcludedEvalJob::as_select())
        .first(conn)
        .await
        .optional()
        .map(|concluded_job| concluded_job.map(Into::into))
        .map_err(Into::into)
}

pub async fn insert_concluded_jobs<U>(
    conn: &mut Object<AsyncPgConnection>,
    concluded_jobs: U,
) -> Result<usize, SubmitterError>
where
    U: Insertable<concluded_eval_job::table>,
    <U as Insertable<concluded_eval_job::table>>::Values:
        QueryId + Send + CanInsertInSingleQuery<Pg> + QueryFragment<Pg>,
{
    diesel::insert_into(concluded_eval_job::dsl::concluded_eval_job)
        .values(concluded_jobs)
        .execute(conn)
        .await
        .map_err(Into::into)
}

pub async fn insert_job_outputs<U>(
    conn: &mut Object<AsyncPgConnection>,
    job_outputs: U,
) -> Result<Vec<i64>, SubmitterError>
where
    U: Insertable<job_output::table>,
    <U as Insertable<job_output::table>>::Values:
        QueryId + Send + CanInsertInSingleQuery<Pg> + QueryFragment<Pg>,
{
    diesel::insert_into(job_output::dsl::job_output)
        .values(job_outputs)
        .returning(job_output::id)
        .get_results(conn)
        .await
        .map_err(Into::into)
}

pub async fn get_job_output(
    conn: &mut Object<AsyncPgConnection>,
    id: i64,
) -> Result<Option<db::models::JobOutput>, SubmitterError> {
    job_output::dsl::job_output
        .filter(job_output::dsl::id.eq(id))
        .select(db::models::JobOutput::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(Into::into)
}

pub async fn get_job_outputs(
    conn: &mut Object<AsyncPgConnection>,
    job_uuid: Uuid,
    end: bool,
    number: i64,
) -> Result<Vec<db::models::JobOutput>, SubmitterError> {
    if end {
        sql_query(
            "
              SELECT *
              FROM (
                SELECT *
                FROM job_output
                WHERE job_id = $1
                ORDER BY (attr_id, time) DESC
                LIMIT $2
              )
              ORDER BY time ASC;
            ",
        )
        .bind::<sql_types::Uuid, _>(job_uuid)
        .bind::<sql_types::BigInt, _>(number)
        .load::<db::models::JobOutput>(conn)
        .await
        .map_err(Into::into)
    } else {
        job_output::dsl::job_output
            .filter(job_output::dsl::job_id.eq(job_uuid))
            .select(db::models::JobOutput::as_select())
            .order_by(job_output::dsl::time.asc())
            .limit(number)
            .load(conn)
            .await
            .map_err(Into::into)
    }
}

#[derive(QueryableByName)]
#[diesel(table_name = crate::schema::job_attribute)]
struct JobAttributeId {
    id: i64,
}

pub async fn insert_job_attributes<'a>(
    conn: &mut Object<AsyncPgConnection>,
    job_attributes: &Vec<NewJobAttribute<'a>>,
) -> Result<Vec<i64>, SubmitterError>
where
{
    if !job_attributes.is_empty() {
        let placeholders = (1..=job_attributes.len())
            .into_iter()
            .map(|idx| format!("( ${} )", idx))
            .intersperse(", ".to_owned())
            .collect::<String>();
        let mut query = sql_query(format!(
            r#"
      WITH job_attribute_values("attr_path") AS (
          VALUES {}
      ), new_job_attribute AS (
          INSERT INTO job_attribute ("attr_path")
          SELECT attr_path FROM job_attribute_values
          ON CONFLICT("attr_path") DO NOTHING
          RETURNING "id"
      ) SELECT "id"
          FROM new_job_attribute
         UNION
        SELECT job_attribute.id
          FROM job_attribute, job_attribute_values
         WHERE job_attribute.attr_path = job_attribute_values.attr_path
    "#,
            placeholders
        ))
        .into_boxed();

        for job_attribute in job_attributes {
            query = query.bind::<Array<Text>, _>(job_attribute.attr_path);
        }
        query
            .load(conn)
            .await
            .map_err(Into::into)
            .map(|ids: Vec<JobAttributeId>| ids.into_iter().map(|id| id.id).collect())
    } else {
        Ok(Vec::new())
    }
}

pub async fn get_builder(
    conn: &mut Object<AsyncPgConnection>,
    uuid: Uuid,
) -> Result<Option<db::models::Builder>, SubmitterError> {
    builder::dsl::builder
        .filter(builder::dsl::id.eq(uuid))
        .select(db::models::Builder::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(Into::into)
}

pub async fn get_builders(
    conn: &mut Object<AsyncPgConnection>,
    page: i64,
    count: i64,
) -> Result<(Vec<models::Builder>, i64), SubmitterError> {
    conn.transaction(async |mut conn| {
        let eval_jobs = builder::dsl::builder
            .select(db::models::Builder::as_select())
            .limit(count)
            .offset(page * count)
            .load(&mut conn)
            .await?
            .into_iter()
            .map(Into::into)
            .collect::<Vec<_>>()
            .into();
        let total = eval_job::dsl::eval_job
            .select(diesel::dsl::count(eval_job::dsl::id))
            .first(&mut conn)
            .await?;

        Ok((eval_jobs, total))
    })
    .await
}

pub trait PgNotifiable {
    fn channel() -> String;
    fn to_json(&self) -> Result<String, serde_json::error::Error>;
    fn from_json<S>(string: S) -> Result<Self, serde_json::error::Error>
    where
        S: AsRef<str>,
        Self: Sized;
}

pub async fn notify<T>(
    conn: &mut Object<AsyncPgConnection>,
    payload: T,
) -> Result<usize, SubmitterError>
where
    T: PgNotifiable,
{
    let payload = payload.to_json()?;
    let channel = T::channel();
    log::debug!("pg_notify on channel {} with payload {}", channel, payload);
    // https://markandruth.co.uk/2022/12/20/using-postgres-notify-with-placeholders
    // thanks random person on the internet
    sql_query("SELECT pg_notify($1, $2)")
        .bind::<Text, _>(channel.as_str())
        .bind::<Text, _>(payload)
        .execute(conn)
        .await
        .map_err(Into::into)
}

pub enum DoContinue<T> {
    Continue,
    Stop(T),
}

pub async fn listen<F, T>(
    conn: &mut Object<AsyncPgConnection>,
    listening: Option<Arc<Notify>>,
    mut callback: F,
) -> Result<(), SubmitterError>
where
    F: AsyncFnMut(T) -> DoContinue<Result<(), SubmitterError>>,
    T: PgNotifiable,
{
    let channel = T::channel();
    // safe because channel is essentially a constant
    sql_query(format!("LISTEN {}", channel))
        .execute(conn)
        .await
        .map_err(Into::<SubmitterError>::into)?;

    let mut notifs = std::pin::pin!(conn.notifications_stream());
    if let Some(listening) = listening {
        listening.notify_one();
    }

    log::debug!("pg_listen on channel {}", channel);

    loop {
        if let Some(notif) = notifs.next().await {
            let notif = notif.map_err(Into::<SubmitterError>::into)?;
            log::debug!("got notification {:?} on channel {}", notif, channel);
            if notif.channel == T::channel() {
                match T::from_json(notif.payload) {
                    Ok(t) => match callback(t).await {
                        DoContinue::Continue => {}
                        DoContinue::Stop(res) => break res,
                    },
                    Err(err) => Err(SubmitterError::SerdeError(err))?,
                };
            }
        } else {
            break Ok(());
        }
    }
}

impl DBConnector {
    pub async fn new<S>(
        database_url: S,
    ) -> Result<
        (
            Self,
            impl Future<Output = Result<(), tokio_postgres::Error>>,
        ),
        Box<dyn std::error::Error + Send + Sync>,
    >
    where
        S: AsRef<str>,
    {
        let config = AsyncDieselConnectionManager::<diesel_async::AsyncPgConnection>::new(
            database_url.as_ref(),
        );
        let pool = Pool::builder(config).build()?;
        let (client, connection) = tokio_postgres::connect(database_url.as_ref(), NoTls).await?;

        Ok((
            DBConnector {
                pg_pool: pool,
                pg_client: Arc::new(RwLock::new(client)),
                database_url: database_url.as_ref().to_owned(),
            },
            connection,
        ))
    }

    pub async fn get(&self) -> Result<Object<AsyncPgConnection>, SubmitterError> {
        self.pg_pool.get().await.map_err(Into::into)
    }

    pub fn run_migrations(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut conn = PgConnection::establish(&self.database_url)?;
        conn.run_pending_migrations(MIGRATIONS)?;

        Ok(())
    }
}
