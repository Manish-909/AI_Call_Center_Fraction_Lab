from fastapi import FastAPI, HTTPException, UploadFile, File, Form, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from pydantic import BaseModel
from typing import List, Optional, Dict, Tuple , Any
import sqlite3
import atexit
import uuid
import json
import os
from datetime import datetime
import requests
import logging
import asyncio
import base64
import io
from dotenv import dotenv_values

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI()

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Serve static files from the current directory
app.mount("/static", StaticFiles(directory="UI"), name="static")

# Add explicit routes for HTML files
@app.get("/")
async def root():
    return FileResponse("index.html")

@app.get("/call")
async def call_page():
    return FileResponse("call.html")

@app.get("/vote")
async def vote_page():
    return FileResponse("vote.html")

@app.get("/ticket")
async def ticket_page():
    return FileResponse("ticket.html")

@app.get("/profile")
async def profile_page():
    return FileResponse("profile.html")

env_vars = dotenv_values(".env")
# Groq API configuration
GROQ_API_KEY = env_vars.get("GROQ_API_KEY")
GROQ_API_URL = "https://api.groq.com/openai/v1/chat/completions"
GROQ_MODEL = "llama-3.1-8b-instant"

# Data models
class Message(BaseModel):
    sender: str
    content: str
    timestamp: str
    files: Optional[List[Dict]] = []

class Chat(BaseModel):
    id: str
    title: str
    messages: List[Message]
    created_at: str
    updated_at: str

class ChatCreate(BaseModel):
    title: str

class TicketCreate(BaseModel):
    title: str
    description: str
    category: str
    location: str
    priority: str
    reporter: str

class VoiceMessage(BaseModel):
    chat_id: str
    audio_data: str  # base64 encoded audio
    message_text: Optional[str] = None

# In-memory storage for chats
chats_db = {}

# File to persist data
DATA_FILE = "chats_data.json"
DB_FILE = "tickets.db"

# Enhanced BBMP Knowledge Base
BBMP_KNOWLEDGE_BASE = {
    "report_pothole": {
        "questions": [
            "How do I report a pothole near my home?",
            "What is the fastest way to alert BBMP about road damage?"
        ],
        "responses": [
            "You can report potholes through multiple channels: 1) BBMP's official website at https://site.bbmp.gov.in/departmentwebsites/BBMPIT/fms.html, 2) The 'Fix Pothole' Android app, 3) Calling the 1533 helpline, or 4) WhatsApp messaging to local ward numbers with location and photos.",
            "The quickest way is to register your complaint on the BBMP's dedicated 'Fix Pothole' Android app or call the 1533 helpline. WhatsApp messaging to local ward numbers with location and photos also speeds up notification and response."
        ],
        "sources": [
            "https://site.bbmp.gov.in/departmentwebsites/BBMPIT/fms.html",
            "https://play.google.com/store/apps/details?id=com.indigo.bbmp.fixpothole"
        ]
    },
    "check_repair_status": {
        "questions": [
            "How can I check the status of my road repair complaint?",
            "Where can I track my BBMP complaint status?"
        ],
        "responses": [
            "You can track your complaint status on the BBMP website using your complaint reference number. Alternatively, call the 1533 helpline with your complaint details for status updates.",
            "Visit the BBMP grievance portal at https://bbmp.gov.in/grievance and enter your complaint number to check the current status and expected resolution timeline."
        ],
        "sources": [
            "https://bbmp.gov.in/grievance"
        ]
    },
    "public_services": {
        "questions": [
            "What public services does BBMP provide?",
            "What civic issues can I report to BBMP?"
        ],
        "responses": [
            "BBMP handles road maintenance, garbage collection, street lighting, drainage systems, park maintenance, property tax collection, birth/death certificates, and building plan approvals.",
            "You can report issues related to roads, garbage, street lights, drainage, parks, public safety, water logging, and illegal constructions to BBMP through their helpline or online portals."
        ],
        "sources": [
            "https://bbmp.gov.in/services"
        ]
    },
    "general_contact": {
        "questions": [
            "How do I contact BBMP?",
            "What are BBMP's contact details?"
        ],
        "responses": [
            "BBMP can be contacted through: Helpline: 1533, Email: commissioner@bbmp.gov.in, Website: https://bbmp.gov.in, or visit your local ward office during working hours.",
            "For immediate assistance, call the 24/7 helpline at 1533. For specific department queries, visit the BBMP website for departmental contact information."
        ],
        "sources": [
            "https://bbmp.gov.in/contact"
        ]
    },
    "ward_offices": {
        "questions": [
            "How do I find my local BBMP ward office?",
            "Where is my nearest BBMP office?"
        ],
        "responses": [
            "BBMP has 198 ward offices across Bengaluru. You can find your ward office details on the BBMP website by entering your area name or PIN code. Ward offices handle local civic issues and complaints.",
            "Visit https://bbmp.gov.in/wards to find your specific ward office location, contact details, and office hours based on your address or locality."
        ],
        "sources": [
            "https://bbmp.gov.in/wards"
        ]
    },
    "property_tax": {
        "questions": [
            "How do I pay my property tax?",
            "Where can I get property tax information?"
        ],
        "responses": [
            "Property tax can be paid online through the BBMP website https://bbmptax.karnataka.gov.in or at any BBMP ward office. You'll need your Property Identification Number (PID) for payment.",
            "BBMP property tax payments are accepted online, at ward offices, or through authorized banks. The online portal provides tax calculation, payment history, and receipt download facilities."
        ],
        "sources": [
            "https://bbmptax.karnataka.gov.in"
        ]
    }
}

def load_data():
    """Load chats data from file"""
    global chats_db
    try:
        if os.path.exists(DATA_FILE):
            with open(DATA_FILE, 'r') as f:
                data = json.load(f)
                chats_db = {chat_id: chat_data for chat_id, chat_data in data.items()}
                logger.info(f"Loaded {len(chats_db)} chats from {DATA_FILE}")
    except Exception as e:
        logger.error(f"Error loading data: {e}")
        chats_db = {}
    
    # Initialize DB
    try:
        init_ticket_db()
    except Exception as e:
        logger.error(f"Error initializing ticket DB: {e}")

def save_data():
    """Save chats data to file"""
    try:
        with open(DATA_FILE, 'w') as f:
            serializable_data = {}
            for chat_id, chat_data in chats_db.items():
                serializable_data[chat_id] = chat_data
            json.dump(serializable_data, f, indent=2)
        logger.info(f"Saved {len(chats_db)} chats to {DATA_FILE}")
    except Exception as e:
        logger.error(f"Error saving data: {e}")

def get_db_connection():
    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    return conn

def init_ticket_db():
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute('''
        CREATE TABLE IF NOT EXISTS tickets (
            id TEXT PRIMARY KEY,
            title TEXT,
            description TEXT,
            category TEXT,
            location TEXT,
            priority TEXT,
            reporter TEXT,
            status TEXT,
            statusText TEXT,
            dateRaised TEXT,
            lastUpdate TEXT,
            votes INTEGER,
            yesVotes INTEGER,
            noVotes INTEGER,
            abstainVotes INTEGER,
            confidence REAL,
            documents INTEGER,
            impact TEXT,
            assignedDepartment TEXT,
            resolutionETA TEXT,
            comments TEXT,
            created_from_chat INTEGER,
            source_chat_id TEXT,
            validation_required INTEGER
        )
    ''')
    conn.commit()
    conn.close()

def insert_ticket_to_db(ticket: Dict):
    logger.info(f"Inserting ticket into DB: id={ticket.get('id')} title={ticket.get('title')}")
    conn = get_db_connection()
    cur = conn.cursor()
    comments_json = json.dumps(ticket.get('comments', [])) if ticket.get('comments') is not None else json.dumps([])
    try:
        cur.execute('''
            INSERT OR REPLACE INTO tickets 
            (id, title, description, category, location, priority, reporter, status, statusText, 
             dateRaised, lastUpdate, votes, yesVotes, noVotes, abstainVotes, confidence, documents, 
             impact, assignedDepartment, resolutionETA, comments, created_from_chat, source_chat_id, validation_required)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            ticket.get('id'),
            ticket.get('title'),
            ticket.get('description'),
            ticket.get('category'),
            ticket.get('location'),
            ticket.get('priority'),
            ticket.get('reporter'),
            ticket.get('status'),
            ticket.get('statusText'),
            ticket.get('dateRaised'),
            ticket.get('lastUpdate'),
            ticket.get('votes', 0),
            int(ticket.get('yesVotes', 0)),
            int(ticket.get('noVotes', 0)),
            int(ticket.get('abstainVotes', 0)),
            float(ticket.get('confidence', 0)),
            int(ticket.get('documents', 0)),
            ticket.get('impact', ''),
            ticket.get('assignedDepartment', ''),
            ticket.get('resolutionETA', ''),
            comments_json,
            1 if ticket.get('created_from_chat', False) else 0,
            ticket.get('source_chat_id', ''),
            1 if ticket.get('validation_required', False) else 0
        ))
        conn.commit()
        logger.info(f"Ticket inserted successfully: id={ticket.get('id')}")
    except Exception as e:
        logger.error(f"Error inserting ticket into DB: {e} - ticket={ticket}")
        conn.rollback()
        raise
    finally:
        conn.close()

def fetch_all_tickets_from_db() -> List[Dict]:
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute('SELECT * FROM tickets ORDER BY dateRaised DESC')
    rows = cur.fetchall()
    tickets = []
    for r in rows:
        comments = []
        try:
            comments = json.loads(r['comments']) if r['comments'] else []
        except Exception:
            comments = []
        tickets.append({
            'id': r['id'],
            'title': r['title'],
            'description': r['description'],
            'category': r['category'],
            'status': r['status'],
            'statusText': r['statusText'],
            'priority': r['priority'],
            'location': r['location'],
            'dateRaised': r['dateRaised'],
            'lastUpdate': r['lastUpdate'],
            'votes': r['votes'],
            'yesVotes': r['yesVotes'] if 'yesVotes' in r.keys() else 0,
            'noVotes': r['noVotes'] if 'noVotes' in r.keys() else 0,
            'abstainVotes': r['abstainVotes'] if 'abstainVotes' in r.keys() else 0,
            'confidence': r['confidence'],
            'reporter': r['reporter'],
            'documents': r['documents'] if 'documents' in r.keys() else 0,
            'impact': r['impact'] if 'impact' in r.keys() else '',
            'assignedDepartment': r['assignedDepartment'] if 'assignedDepartment' in r.keys() else '',
            'resolutionETA': r['resolutionETA'] if 'resolutionETA' in r.keys() else '',
            'comments': comments,
            'created_from_chat': bool(r['created_from_chat']) if 'created_from_chat' in r.keys() else False,
            'source_chat_id': r['source_chat_id'] if 'source_chat_id' in r.keys() else '',
            'validation_required': bool(r['validation_required']) if 'validation_required' in r.keys() else False
        })
    conn.close()
    return tickets

# Ensure DB is closed cleanly on exit
atexit.register(lambda: None)

# Load data on startup
load_data()

def query_groq_model(prompt: str, context: str = "") -> str:
    """
    Query the Groq API with enhanced BBMP context
    """
    try:
        # Enhanced prompt with BBMP context
        enhanced_prompt = f"""
        You are a helpful BBMP (Bruhat Bengaluru Mahanagara Palike) assistant for Bengaluru municipal services. 
        Your role is to help citizens with civic issues, complaints, and information about BBMP services.
        
        Context about BBMP services:
        {context}
        
        User Question: {prompt}
        
        Please provide a helpful, accurate response focused on BBMP services in Bengaluru. 
        If you're not sure about specific details, just answer them "I can't answer".
        
        Keep responses clear, concise, and actionable. Include specific contact information when relevant.
        
        Response:
        """
        
        headers = {
            "Authorization": f"Bearer {GROQ_API_KEY}",
            "Content-Type": "application/json"
        }
        
        payload = {
            "model": GROQ_MODEL,
            "messages": [
                {
                    "role": "system",
                    "content": "You are a helpful BBMP assistant for Bengaluru municipal services."
                },
                {
                    "role": "user",
                    "content": enhanced_prompt
                }
            ],
            "temperature": 0.7,
            "max_tokens": 1024
        }
        
        logger.info(f"Sending request to Groq API with model: {GROQ_MODEL}")
        response = requests.post(GROQ_API_URL, json=payload, headers=headers, timeout=60)
        response.raise_for_status()
        
        result = response.json()
        return result["choices"][0]["message"]["content"]
        
    except requests.exceptions.ConnectionError:
        logger.error("Cannot connect to Groq API")
        return "I'm currently unable to connect to the AI service. Please check your internet connection. For immediate BBMP assistance, call the helpline at 1533."
    except requests.exceptions.Timeout:
        logger.error("Groq API request timed out")
        return "The AI service is taking too long to respond. Please try again later or contact BBMP helpline at 1533 for immediate assistance."
    except requests.exceptions.RequestException as e:
        logger.error(f"Error querying Groq API: {e}")
        return "I'm currently unable to connect to the AI service. Please try again later or contact BBMP helpline at 1533 for immediate assistance."
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        return "I encountered an error while processing your request. Please try again."

def find_relevant_bbmp_context(user_message: str) -> tuple:
    """
    Find relevant BBMP context based on user message
    """
    user_message_lower = user_message.lower()
    context_parts = []
    sources = []
    
    # Check for relevant categories
    if any(word in user_message_lower for word in ['pothole', 'road', 'damage', 'repair', 'street']):
        context_parts.append(BBMP_KNOWLEDGE_BASE["report_pothole"]["responses"][0])
        sources.extend(BBMP_KNOWLEDGE_BASE["report_pothole"]["sources"])
    
    if any(word in user_message_lower for word in ['status', 'track', 'complaint', 'update', 'progress']):
        context_parts.append(BBMP_KNOWLEDGE_BASE["check_repair_status"]["responses"][0])
        sources.extend(BBMP_KNOWLEDGE_BASE["check_repair_status"]["sources"])
    
    if any(word in user_message_lower for word in ['service', 'complaint', 'garbage', 'streetlight', 'drainage', 'clean']):
        context_parts.append(BBMP_KNOWLEDGE_BASE["public_services"]["responses"][0])
        sources.extend(BBMP_KNOWLEDGE_BASE["public_services"]["sources"])
    
    if any(word in user_message_lower for word in ['contact', 'helpline', 'number', 'email', 'office', 'call']):
        context_parts.append(BBMP_KNOWLEDGE_BASE["general_contact"]["responses"][0])
        sources.extend(BBMP_KNOWLEDGE_BASE["general_contact"]["sources"])
    
    if any(word in user_message_lower for word in ['ward', 'meeting', 'grievance', 'local office']):
        context_parts.append(BBMP_KNOWLEDGE_BASE["ward_offices"]["responses"][0])
        sources.extend(BBMP_KNOWLEDGE_BASE["ward_offices"]["sources"])
    
    if any(word in user_message_lower for word in ['property', 'tax', 'khatha', 'payment']):
        context_parts.append(BBMP_KNOWLEDGE_BASE["property_tax"]["responses"][0])
        sources.extend(BBMP_KNOWLEDGE_BASE["property_tax"]["sources"])
    
    # Fallback context
    if not context_parts:
        context_parts.append("BBMP provides various civic services including road maintenance, waste management, water supply, and public infrastructure. Citizens can contact BBMP through helpline 1533, WhatsApp, or ward offices.")
        sources.append("https://site.bbmp.gov.in/contact.html")
    
    return "\n".join(context_parts), list(set(sources))  # Remove duplicates

def create_ticket_from_form(ticket_data: Dict) -> Dict:
    """
    Create a comprehensive ticket from form data
    """
    try:
        logger.info(f"Creating ticket from form data: {ticket_data}")
        ticket_id = f"TKT-{datetime.now().strftime('%Y%m%d')}-{str(uuid.uuid4())[:4].upper()}"
        
        # Determine status and department based on category and priority
        category = ticket_data.get('category', 'General')
        priority = ticket_data.get('priority', 'Medium')
        
        department_mapping = {
            'Road Repair': 'Road Maintenance',
            'Garbage Collection': 'Solid Waste Management',
            'Street Lights': 'Electrical Department',
            'Water Supply': 'Water Board',
            'Drainage': 'Storm Water Drain',
            'Parks': 'Horticulture Department',
            'Public Safety': 'Public Safety Division',
            'Other': 'General Administration'
        }
        
        assigned_department = department_mapping.get(category, 'General Administration')
        
        # Calculate confidence score based on description completeness
        description = ticket_data.get('description', '')
        confidence_factors = [
            20 if len(description) > 50 else 0,  # Detailed description
            20 if 'location' in ticket_data and ticket_data['location'] else 0,  # Specific location
            10 if any(word in description.lower() for word in ['emergency', 'urgent', 'danger', 'safety']) else 0,  # Safety keywords
            10 if priority == 'High' else 5 if priority == 'Medium' else 0,  # Priority based
        ]
        confidence_score = min(80 + sum(confidence_factors), 95)  # Base 80 + factors, max 95
        
        # Determine impact level
        impact_mapping = {
            'High': 'High',
            'Medium': 'Medium', 
            'Low': 'Low'
        }
        
        # Estimate resolution ETA based on priority and category
        eta_mapping = {
            'High': '48 hours',
            'Medium': '1-2 weeks',
            'Low': '3-4 weeks'
        }
        
        ticket = {
            'id': ticket_id,
            'title': ticket_data.get('title', 'Untitled Ticket'),
            'description': description,
            'category': category,
            'location': ticket_data.get('location', ''),
            'priority': priority,
            'reporter': ticket_data.get('reporter', 'Citizen User'),
            'status': 'pending',
            'statusText': 'Pending Review',
            'dateRaised': datetime.now().strftime('%b %d, %Y at %I:%M %p'),
            'lastUpdate': datetime.now().strftime('%b %d, %Y at %I:%M %p'),
            'votes': 0,
            'yesVotes': 0,
            'noVotes': 0,
            'abstainVotes': 0,
            'confidence': confidence_score,
            'documents': 0,
            'impact': impact_mapping.get(priority, 'Medium'),
            'assignedDepartment': assigned_department,
            'resolutionETA': eta_mapping.get(priority, '2 weeks'),
            'comments': [],
            'created_from_chat': False,
            'source_chat_id': '',
            'validation_required': True
        }
        
        # Persist to SQLite
        try:
            insert_ticket_to_db(ticket)
            logger.info(f"Created ticket: {ticket_id} with confidence {confidence_score}%")
        except Exception as db_err:
            logger.error(f"Failed to persist ticket {ticket_id}: {db_err}")
            raise

        return ticket

    except Exception as e:
        logger.error(f"Error creating ticket: {e}")
        raise

def generate_ai_response(user_message: str, files: List[UploadFile] = None) -> str:
    """
    Generate AI response using Groq API with RAG enhancement
    """
    try:
        # Get relevant BBMP context for normal queries
        context, sources = find_relevant_bbmp_context(user_message)
        
        # Add file context if any files are uploaded
        file_context = ""
        if files:
            file_names = [file.filename for file in files]
            file_context = f"\n\nUser has uploaded {len(files)} file(s): {', '.join(file_names)}. Please consider this in your response if relevant."
        
        # Query the Groq API
        ai_response = query_groq_model(user_message + file_context, context)
        
        return ai_response
        
    except Exception as e:
        logger.error(f"Error generating AI response: {e}")
        return "I apologize, but I encountered an error while processing your request. Please try again or contact BBMP helpline at 1533 for immediate assistance."

# WebSocket connection manager for voice calls
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)

    async def send_personal_message(self, message: str, websocket: WebSocket):
        await websocket.send_text(message)

    async def broadcast(self, message: str):
        for connection in self.active_connections:
            try:
                await connection.send_text(message)
            except Exception as e:
                logger.error(f"Error broadcasting message: {e}")

manager = ConnectionManager()

# API Routes
@app.get("/get_chats", response_model=List[Dict])
async def get_chats():
    """Get all chats in simplified format for frontend"""
    try:
        chats_list = []
        for chat_id, chat_data in chats_db.items():
            # Get last message for preview
            last_message = "No messages yet"
            if chat_data.get('messages'):
                last_message_obj = chat_data['messages'][-1]
                last_message = last_message_obj.get('content', 'No messages yet')
                if len(last_message) > 50:
                    last_message = last_message[:50] + '...'
            
            chat_info = {
                'id': chat_id,
                'name': chat_data.get('title', 'Untitled Chat'),
                'last_message': last_message,
                'last_updated': chat_data.get('updated_at', chat_data.get('created_at', datetime.now().isoformat()))
            }
            chats_list.append(chat_info)
        
        # Sort by last updated (newest first)
        chats_list.sort(key=lambda x: x['last_updated'], reverse=True)
        return chats_list
    except Exception as e:
        logger.error(f"Error retrieving chats: {e}")
        raise HTTPException(status_code=500, detail=f"Error retrieving chats: {str(e)}")

@app.get("/get_messages/{chat_id}", response_model=List[Dict])
async def get_messages(chat_id: str):
    """Get messages for a specific chat"""
    if chat_id not in chats_db:
        raise HTTPException(status_code=404, detail="Chat not found")
    
    try:
        chat_data = chats_db[chat_id]
        messages = chat_data.get('messages', [])
        
        # Convert messages to frontend format
        formatted_messages = []
        for msg in messages:
            formatted_msg = {
                'sender': msg.get('sender', 'user'),
                'text': msg.get('content', ''),
                'timestamp': msg.get('timestamp', datetime.now().isoformat()),
                'files': msg.get('files', [])
            }
            formatted_messages.append(formatted_msg)
        
        return formatted_messages
    except Exception as e:
        logger.error(f"Error retrieving messages for chat {chat_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Error retrieving messages: {str(e)}")

@app.post("/create_chat", response_model=Dict)
async def create_chat(chat_create: ChatCreate):
    """Create a new chat"""
    try:
        chat_id = str(uuid.uuid4())
        now = datetime.now().isoformat()
        
        chat_data = {
            'title': chat_create.title,
            'messages': [],
            'created_at': now,
            'updated_at': now
        }
        
        chats_db[chat_id] = chat_data
        save_data()
        
        logger.info(f"Created new chat: {chat_id} with title: {chat_create.title}")
        
        return {
            'id': chat_id,
            'name': chat_create.title,
            'last_message': 'No messages yet',
            'last_updated': now
        }
    except Exception as e:
        logger.error(f"Error creating chat: {e}")
        raise HTTPException(status_code=500, detail=f"Error creating chat: {str(e)}")

@app.delete("/delete_chat/{chat_id}")
async def delete_chat(chat_id: str):
    """Delete a chat"""
    if chat_id not in chats_db:
        raise HTTPException(status_code=404, detail="Chat not found")

    try:
        del chats_db[chat_id]
        save_data()
        logger.info(f"Deleted chat: {chat_id}")
        return {"message": "Chat deleted successfully"}
    except Exception as e:
        logger.error(f"Error deleting chat {chat_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Error deleting chat: {str(e)}")

@app.post("/chats/{chat_id}/message")
async def post_chat_message(chat_id: str, message: str = Form(""), files: List[UploadFile] = File(None)):
    """Send message to chat and get AI response"""
    if chat_id not in chats_db:
        raise HTTPException(status_code=404, detail="Chat not found")

    try:
        chat_data = chats_db[chat_id]

        # Save uploaded files (if any)
        saved_files = []
        if files:
            os.makedirs("uploads", exist_ok=True)
            for f in files:
                content = await f.read()
                file_ext = os.path.splitext(f.filename)[1]
                unique_name = f"{uuid.uuid4()}{file_ext}"
                file_path = os.path.join("uploads", unique_name)
                with open(file_path, "wb") as buf:
                    buf.write(content)
                saved_files.append({
                    'id': str(uuid.uuid4()),
                    'name': f.filename,
                    'path': file_path,
                    'size': len(content),
                    'uploaded_at': datetime.now().isoformat()
                })

        # Add user message
        user_message = {
            "sender": "user",
            "content": message,
            "timestamp": datetime.now().isoformat(),
            "files": saved_files
        }
        chat_data.setdefault('messages', []).append(user_message)

        # Generate AI response
        ai_response_content = generate_ai_response(message, files if files else None)

        # Add AI message
        ai_message = {
            "sender": "ai",
            "content": ai_response_content,
            "timestamp": datetime.now().isoformat(),
            "files": []
        }
        chat_data['messages'].append(ai_message)

        # Update timestamp and persist
        chat_data['updated_at'] = datetime.now().isoformat()
        save_data()

        return {'response': ai_response_content}

    except Exception as e:
        logger.error(f"Error in /chats/{chat_id}/message: {e}")
        raise HTTPException(status_code=500, detail=f"Error processing message: {str(e)}")

@app.get("/get_tickets", response_model=List[Dict])
async def get_tickets():
    """Get all tickets for voting page"""
    try:
        tickets_list = fetch_all_tickets_from_db()
        return tickets_list
    except Exception as e:
        logger.error(f"Error retrieving tickets: {e}")
        raise HTTPException(status_code=500, detail=f"Error retrieving tickets: {str(e)}")

@app.get('/ticket/{ticket_id}', response_model=Dict)
async def get_ticket(ticket_id: str):
    """Get single ticket by ID"""
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute('SELECT * FROM tickets WHERE id = ?', (ticket_id,))
        r = cur.fetchone()
        if not r:
            conn.close()
            raise HTTPException(status_code=404, detail='Ticket not found')

        comments = []
        try:
            comments = json.loads(r['comments']) if r['comments'] else []
        except Exception:
            comments = []

        ticket = {
            'id': r['id'],
            'title': r['title'],
            'description': r['description'],
            'category': r['category'],
            'status': r['status'],
            'statusText': r['statusText'],
            'priority': r['priority'],
            'location': r['location'],
            'dateRaised': r['dateRaised'],
            'lastUpdate': r['lastUpdate'],
            'votes': r['votes'],
            'yesVotes': r['yesVotes'] if 'yesVotes' in r.keys() else 0,
            'noVotes': r['noVotes'] if 'noVotes' in r.keys() else 0,
            'abstainVotes': r['abstainVotes'] if 'abstainVotes' in r.keys() else 0,
            'confidence': r['confidence'],
            'reporter': r['reporter'],
            'documents': r['documents'] if 'documents' in r.keys() else 0,
            'impact': r['impact'] if 'impact' in r.keys() else '',
            'assignedDepartment': r['assignedDepartment'] if 'assignedDepartment' in r.keys() else '',
            'resolutionETA': r['resolutionETA'] if 'resolutionETA' in r.keys() else '',
            'comments': comments,
            'created_from_chat': bool(r['created_from_chat']) if 'created_from_chat' in r.keys() else False,
            'source_chat_id': r['source_chat_id'] if 'source_chat_id' in r.keys() else '',
            'validation_required': bool(r['validation_required']) if 'validation_required' in r.keys() else False
        }
        conn.close()
        return ticket
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error retrieving ticket {ticket_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Error retrieving ticket: {str(e)}")

@app.post("/vote_ticket/{ticket_id}")
async def vote_ticket(ticket_id: str, vote_data: Dict):
    """Cast a vote on a ticket"""
    try:
        # Fetch current ticket
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute('SELECT * FROM tickets WHERE id = ?', (ticket_id,))
        ticket_row = cur.fetchone()
        
        if not ticket_row:
            conn.close()
            raise HTTPException(status_code=404, detail="Ticket not found")

        # Read existing counts safely
        yes = int(ticket_row['yesVotes']) if 'yesVotes' in ticket_row.keys() and ticket_row['yesVotes'] is not None else 0
        no = int(ticket_row['noVotes']) if 'noVotes' in ticket_row.keys() and ticket_row['noVotes'] is not None else 0
        abstain = int(ticket_row['abstainVotes']) if 'abstainVotes' in ticket_row.keys() and ticket_row['abstainVotes'] is not None else 0

        # Update vote counts
        vote_type = (vote_data.get('vote') or '').lower()
        if vote_type == 'yes':
            yes += 1
            cur.execute('UPDATE tickets SET yesVotes = ? WHERE id = ?', (yes, ticket_id))
        elif vote_type == 'no':
            no += 1
            cur.execute('UPDATE tickets SET noVotes = ? WHERE id = ?', (no, ticket_id))
        elif vote_type == 'abstain':
            abstain += 1
            cur.execute('UPDATE tickets SET abstainVotes = ? WHERE id = ?', (abstain, ticket_id))
        else:
            conn.close()
            raise HTTPException(status_code=400, detail="Invalid vote type. Use 'yes', 'no', or 'abstain'.")

        # Update total votes
        total_votes = yes + no + abstain
        cur.execute('UPDATE tickets SET votes = ? WHERE id = ?', (total_votes, ticket_id))

        conn.commit()
        conn.close()

        return {
            'message': f'Vote ({vote_type}) recorded successfully',
            'yesVotes': yes,
            'noVotes': no,
            'abstainVotes': abstain,
            'totalVotes': total_votes
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error voting on ticket {ticket_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Error recording vote: {str(e)}")

@app.post('/create_ticket')
async def create_ticket(payload: Dict):
    """Create a ticket from the UI form and persist to DB"""
    try:
        logger.info(f"Create ticket payload from UI: {payload}")
        ticket = create_ticket_from_form(payload)
        return {"message": "created", "id": ticket.get('id')}
    except Exception as e:
        logger.exception(f"Create ticket failed: {e}")
        raise HTTPException(status_code=500, detail=str(e))

# Voice Call Endpoints
@app.websocket("/ws/voice_call/{chat_id}")
async def websocket_voice_call(websocket: WebSocket, chat_id: str):
    """WebSocket endpoint for real-time voice call interaction"""
    await manager.connect(websocket)
    try:
        while True:
            # Receive audio data or text message from client
            data = await websocket.receive_text()
            message_data = json.loads(data)
            
            if message_data.get('type') == 'audio':
                # Handle audio data (base64 encoded)
                audio_data = message_data.get('audio_data')
                # Process audio and generate response
                # For now, we'll use text messages for AI responses
                pass
                
            elif message_data.get('type') == 'text':
                # Handle text message from speech recognition
                user_message = message_data.get('message', '')
                
                if user_message:
                    # Generate AI response
                    ai_response = generate_ai_response(user_message)
                    
                    # Send AI response back to client
                    response_data = {
                        'type': 'response',
                        'message': ai_response,
                        'timestamp': datetime.now().isoformat()
                    }
                    await manager.send_personal_message(json.dumps(response_data), websocket)
                    
                    # Also save to chat history
                    if chat_id in chats_db:
                        chat_data = chats_db[chat_id]
                        
                        # Add user message
                        user_msg = {
                            "sender": "user",
                            "content": user_message,
                            "timestamp": datetime.now().isoformat(),
                            "files": []
                        }
                        chat_data.setdefault('messages', []).append(user_msg)
                        
                        # Add AI message
                        ai_msg = {
                            "sender": "ai",
                            "content": ai_response,
                            "timestamp": datetime.now().isoformat(),
                            "files": []
                        }
                        chat_data['messages'].append(ai_msg)
                        chat_data['updated_at'] = datetime.now().isoformat()
                        save_data()
            
            elif message_data.get('type') == 'call_status':
                # Handle call status updates
                status = message_data.get('status')
                logger.info(f"Voice call status for chat {chat_id}: {status}")
                
    except WebSocketDisconnect:
        manager.disconnect(websocket)
        logger.info(f"Voice call WebSocket disconnected for chat {chat_id}")

@app.post("/voice_call/start")
async def start_voice_call(chat_id: str):
    """Initialize a voice call session"""
    if chat_id not in chats_db:
        raise HTTPException(status_code=404, detail="Chat not found")
    
    # Create a unique call session ID
    call_session_id = str(uuid.uuid4())
    
    logger.info(f"Voice call session started: {call_session_id} for chat: {chat_id}")
    
    return {
        "call_session_id": call_session_id,
        "status": "started",
        "message": "Voice call session initialized"
    }

@app.post("/voice_call/send_audio")
async def send_voice_audio(voice_message: VoiceMessage):
    """Process voice audio and return AI response"""
    try:
        chat_id = voice_message.chat_id
        if chat_id not in chats_db:
            raise HTTPException(status_code=404, detail="Chat not found")
        
        # In a real implementation, you would:
        # 1. Decode the base64 audio data
        # 2. Convert speech to text using a speech recognition service
        # 3. Process the text with the AI model
        # 4. Convert the AI response to speech
        # 5. Return the audio response
        
        # For now, we'll use the provided message_text or generate a response
        user_message = voice_message.message_text or "Voice message received"
        
        # Generate AI response
        ai_response = generate_ai_response(user_message)
        
        # Save to chat history
        chat_data = chats_db[chat_id]
        
        # Add user message
        user_msg = {
            "sender": "user",
            "content": user_message,
            "timestamp": datetime.now().isoformat(),
            "files": []
        }
        chat_data.setdefault('messages', []).append(user_msg)
        
        # Add AI message
        ai_msg = {
            "sender": "ai",
            "content": ai_response,
            "timestamp": datetime.now().isoformat(),
            "files": []
        }
        chat_data['messages'].append(ai_msg)
        chat_data['updated_at'] = datetime.now().isoformat()
        save_data()
        
        return {
            "response": ai_response,
            "status": "success",
            "timestamp": datetime.now().isoformat()
        }
        
    except Exception as e:
        logger.error(f"Error processing voice audio: {e}")
        raise HTTPException(status_code=500, detail=f"Error processing voice message: {str(e)}")

@app.post("/voice_call/end")
async def end_voice_call(chat_id: str):
    """End a voice call session"""
    logger.info(f"Voice call session ended for chat: {chat_id}")
    
    return {
        "status": "ended",
        "message": "Voice call session terminated"
    }

@app.get("/voice_call/status/{chat_id}")
async def get_voice_call_status(chat_id: str):
    """Get the status of an ongoing voice call"""
    # In a real implementation, you would track active call sessions
    # For now, return a default status
    return {
        "chat_id": chat_id,
        "status": "no_active_call",
        "active_sessions": 0
    }

# Health check endpoint
@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {
        "status": "healthy",
        "timestamp": datetime.now().isoformat(),
        "active_chats": len(chats_db),
        "groq_api_available": bool(GROQ_API_KEY)
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True
    )