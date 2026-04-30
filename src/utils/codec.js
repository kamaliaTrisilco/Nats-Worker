import { StringCodec } from "nats";

export const sc = StringCodec();

export const encode = (data) => sc.encode(JSON.stringify(data));
export const decode = (data) => JSON.parse(sc.decode(data));
