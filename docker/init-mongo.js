const database = db.getSiblingDB(process.env.MONGO_INITDB_DATABASE);
database.createUser({
    user: "trilia",
    pwd: process.env.MONGO_APP_PASSWORD,
    roles: [{ role: "readWrite", db: database.getName() }]
});
