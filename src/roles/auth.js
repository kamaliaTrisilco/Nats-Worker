import jwt from "jsonwebtoken";
import { decode, encode } from "../utils/codec.js";

const SECRET_KEY = process.env.JWT_SECRET || "your-tech-secret-change-me";

export async function startAuthService(nc) {
    const sub = nc.subscribe("auth.v1.validate");
    console.log("Auth Service listening on 'auth.v1.validate'...");

    for await (const msg of sub) {
        try {
            const { token } = decode(msg.data);
            
            // Verify the JWT
            const decoded = jwt.verify(token, SECRET_KEY);
            
            // Reply with user info if valid
            msg.respond(encode({ 
                valid: true, 
                user: decoded 
            }));
        } catch (err) {
            msg.respond(encode({ 
                valid: false, 
                error: err.message || "Invalid Token" 
            }));
        }
    }
}
