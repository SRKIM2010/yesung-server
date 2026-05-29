import asyncio
import json
import random
import logging
import websockets

# Setup logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

# Game Constants
MAP_WIDTH = 2000
MAP_HEIGHT = 2000
MAX_PLAYERS_PER_ROOM = 10
MATCH_DURATION = 120  # seconds

# Global rooms dictionary: room_code -> room_state
ROOMS = {}

class Room:
    def __init__(self, code):
        self.code = code
        self.players = {}  # websocket -> player_id
        self.player_data = {}  # player_id -> dict
        self.boxes = {}  # box_id -> dict
        self.cubes = {}  # cube_id -> dict
        self.timer = MATCH_DURATION
        self.game_started = False
        self.game_loop_task = None
        self.spawn_boxes()

    def spawn_boxes(self):
        self.boxes.clear()
        self.cubes.clear()
        # Spawn ~15 boxes across the map
        for i in range(15):
            box_id = f"box_{i}"
            # Spawn in a grid-like or random fashion but not too close to the center
            rx = random.randint(200, MAP_WIDTH - 200)
            ry = random.randint(200, MAP_HEIGHT - 200)
            self.boxes[box_id] = {
                "id": box_id,
                "x": rx,
                "y": ry,
                "hp": 3000,
                "maxHp": 3000
            }

    def get_spawn_point(self):
        # Keep players away from each other or just random
        return {
            "x": random.randint(100, MAP_WIDTH - 100),
            "y": random.randint(100, MAP_HEIGHT - 100)
        }

    async def start_game(self):
        if self.game_started:
            return
        self.game_started = True
        self.timer = MATCH_DURATION
        self.spawn_boxes()
        # Reset player stats
        for p_id, p in self.player_data.items():
            spawn = self.get_spawn_point()
            p.update({
                "x": spawn["x"],
                "y": spawn["y"],
                "hp": p["maxHp"],
                "cubes": 0,
                "kills": 0,
                "dead": False,
                "respawnTime": 0,
                "isSuperActive": False,
                "superCharge": 0
            })
        self.game_loop_task = asyncio.create_task(self.game_loop())
        logging.info(f"Game started in Room {self.code}")

    async def game_loop(self):
        try:
            tick_rate = 0.05  # 20 Hz
            last_time = asyncio.get_event_loop().time()
            
            while self.game_started and self.timer > 0:
                await asyncio.sleep(tick_rate)
                
                # Decrement timer
                current_time = asyncio.get_event_loop().time()
                if current_time - last_time >= 1.0:
                    self.timer -= 1
                    last_time = current_time

                # Update respawns
                for p_id, p in self.player_data.items():
                    if p["dead"]:
                        p["respawnTime"] -= tick_rate
                        if p["respawnTime"] <= 0:
                            # Respawn
                            spawn = self.get_spawn_point()
                            p["x"] = spawn["x"]
                            p["y"] = spawn["y"]
                            p["hp"] = p["maxHp"]
                            p["dead"] = False
                            p["cubes"] = max(0, p["cubes"] - 2) # lose some cubes on death
                            p["superCharge"] = 0
                            logging.info(f"Player {p['name']} respawned.")

                # Broadcast state
                await self.broadcast({
                    "type": "state",
                    "players": self.player_data,
                    "boxes": self.boxes,
                    "cubes": self.cubes,
                    "timer": self.timer
                })

            # Game Over
            self.game_started = False
            ranks = sorted(self.player_data.values(), key=lambda x: (x["kills"], x["cubes"]), reverse=True)
            await self.broadcast({
                "type": "game_over",
                "ranks": ranks
            })
            logging.info(f"Game over in Room {self.code}")
            
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logging.error(f"Error in game loop for Room {self.code}: {e}")

    async def broadcast(self, message):
        if not self.players:
            return
        payload = json.dumps(message)
        # Create a list of sockets to avoid modification during iteration
        sockets = list(self.players.keys())
        for ws in sockets:
            try:
                await ws.send(payload)
            except websockets.exceptions.ConnectionClosed:
                pass

    def remove_player(self, ws):
        if ws in self.players:
            p_id = self.players[ws]
            del self.players[ws]
            if p_id in self.player_data:
                del self.player_data[p_id]
            if not self.players:
                # Cancel game loop if room is empty
                if self.game_loop_task:
                    self.game_loop_task.cancel()
                return True # Room is now empty
        return False


async def handler(websocket):
    logging.info(f"New connection: {websocket.remote_address}")
    current_room = None
    player_id = None
    
    try:
        async for message in websocket:
            data = json.loads(message)
            msg_type = data.get("type")
            
            if msg_type == "join":
                room_code = data.get("roomCode", "DEFAULT").upper()
                name = data.get("name", "Unknown Player")
                brawler = data.get("brawler", "윤태수")
                max_hp = data.get("maxHp", 4000)
                
                # Generate unique player ID
                player_id = f"p_{random.randint(1000, 9999)}"
                
                if room_code not in ROOMS:
                    ROOMS[room_code] = Room(room_code)
                
                current_room = ROOMS[room_code]
                current_room.players[websocket] = player_id
                
                spawn = current_room.get_spawn_point()
                current_room.player_data[player_id] = {
                    "id": player_id,
                    "name": name,
                    "brawler": brawler,
                    "x": spawn["x"],
                    "y": spawn["y"],
                    "angle": 0,
                    "moving": False,
                    "hp": max_hp,
                    "maxHp": max_hp,
                    "cubes": 0,
                    "kills": 0,
                    "dead": False,
                    "respawnTime": 0,
                    "isSuperActive": False,
                    "superCharge": 0
                }
                
                # Send init message to player
                await websocket.send(json.dumps({
                    "type": "init",
                    "id": player_id,
                    "roomCode": room_code,
                    "mapWidth": MAP_WIDTH,
                    "mapHeight": MAP_HEIGHT
                }))
                
                # Broadcast join notification
                await current_room.broadcast({
                    "type": "chat",
                    "sender": "System",
                    "text": f"{name} ({brawler})님이 입장하셨습니다!"
                })
                
                # Automatically start game if at least one player joins
                if not current_room.game_started:
                    await current_room.start_game()
                    
            elif msg_type == "move":
                if current_room and player_id:
                    p = current_room.player_data.get(player_id)
                    if p and not p["dead"]:
                        p["x"] = data.get("x", p["x"])
                        p["y"] = data.get("y", p["y"])
                        p["angle"] = data.get("angle", p["angle"])
                        p["moving"] = data.get("moving", p["moving"])
                        
            elif msg_type == "shoot":
                if current_room and player_id:
                    p = current_room.player_data.get(player_id)
                    if p and not p["dead"]:
                        # Broadcast shoot event to all other clients to draw projectile
                        await current_room.broadcast({
                            "type": "shoot",
                            "playerId": player_id,
                            "x": data.get("x"),
                            "y": data.get("y"),
                            "targetX": data.get("targetX"),
                            "targetY": data.get("targetY"),
                            "isSuper": data.get("isSuper", False)
                        })
                        
            elif msg_type == "damage":
                if current_room:
                    target_id = data.get("targetId")
                    amount = data.get("amount", 0)
                    attacker_id = player_id
                    
                    target = current_room.player_data.get(target_id)
                    attacker = current_room.player_data.get(attacker_id)
                    
                    if target and not target["dead"] and attacker:
                        target["hp"] = max(0, target["hp"] - amount)
                        
                        # Charging attacker's super on hit
                        if not target["dead"]:
                            attacker["superCharge"] = min(100, attacker["superCharge"] + 15)
                        
                        if target["hp"] <= 0:
                            target["dead"] = True
                            target["respawnTime"] = 5.0  # 5 seconds respawn
                            attacker["kills"] += 1
                            
                            # Drop power cube at victim's location
                            cube_id = f"cube_{random.randint(10000, 99999)}"
                            current_room.cubes[cube_id] = {
                                "id": cube_id,
                                "x": target["x"],
                                "y": target["y"]
                            }
                            
                            # Broadcast kill feed
                            await current_room.broadcast({
                                "type": "kill_feed",
                                "killer": attacker["name"],
                                "victim": target["name"],
                                "killerBrawler": attacker["brawler"],
                                "victimBrawler": target["brawler"]
                            })
                            
            elif msg_type == "box_damage":
                if current_room:
                    box_id = data.get("boxId")
                    amount = data.get("amount", 0)
                    
                    box = current_room.boxes.get(box_id)
                    if box:
                        box["hp"] = max(0, box["hp"] - amount)
                        if box["hp"] <= 0:
                            # Drop power cube at box location
                            cube_id = f"cube_{random.randint(10000, 99999)}"
                            current_room.cubes[cube_id] = {
                                "id": cube_id,
                                "x": box["x"],
                                "y": box["y"]
                            }
                            del current_room.boxes[box_id]
                            
            elif msg_type == "pickup_cube":
                if current_room and player_id:
                    cube_id = data.get("cubeId")
                    p = current_room.player_data.get(player_id)
                    
                    if cube_id in current_room.cubes and p and not p["dead"]:
                        del current_room.cubes[cube_id]
                        p["cubes"] += 1
                        # Increase current HP and max HP
                        p["maxHp"] += 400
                        p["hp"] = min(p["maxHp"], p["hp"] + 800)
                        
                        # Broadcast notification
                        await current_room.broadcast({
                            "type": "effect",
                            "playerId": player_id,
                            "effectType": "pickup"
                        })
                        
            elif msg_type == "super_charge":
                if current_room and player_id:
                    p = current_room.player_data.get(player_id)
                    if p:
                        p["superCharge"] = data.get("charge", p["superCharge"])

            elif msg_type == "super_active":
                if current_room and player_id:
                    p = current_room.player_data.get(player_id)
                    if p:
                        p["isSuperActive"] = data.get("active", False)
                        p["superCharge"] = 0  # reset super
                        await current_room.broadcast({
                            "type": "effect",
                            "playerId": player_id,
                            "effectType": "super"
                        })

            elif msg_type == "restart":
                if current_room:
                    await current_room.start_game()
                    
    except Exception as e:
        logging.error(f"Error handling socket: {e}")
    finally:
        # Client disconnected
        logging.info(f"Disconnected: {websocket.remote_address}")
        if current_room:
            # Get name before deletion
            p_data = current_room.player_data.get(player_id)
            p_name = p_data["name"] if p_data else "Unknown"
            
            is_empty = current_room.remove_player(websocket)
            if is_empty:
                if current_room.code in ROOMS:
                    del ROOMS[current_room.code]
                    logging.info(f"Room {current_room.code} deleted because it is empty.")
            else:
                await current_room.broadcast({
                    "type": "chat",
                    "sender": "System",
                    "text": f"{p_name}님이 퇴장하셨습니다."
                })

async def main():
    # Run server on port 8080
    async with websockets.serve(handler, "0.0.0.0", 8080):
        logging.info("WebSocket Server started on ws://localhost:8080")
        await asyncio.Future()  # run forever

if __name__ == "__main__":
    asyncio.run(main())
